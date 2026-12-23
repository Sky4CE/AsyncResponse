using AsyncResponse.Transports.MongoDB;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using MongoDB.Bson;
using MongoDB.Driver;
using MongoDB.Driver.Core.Clusters;
using MongoDB.Driver.Core.Connections;
using MongoDB.Driver.Core.Servers;
using System.Net;
using Moq;
using Xunit;

namespace AsyncResponse.Tests;

/// <summary>
/// The MongoDB subscriber hosted service: its claim/dispatch loop, the empty-queue wait, the
/// change-stream wake loop and the retry-with-backoff wrapper. The store is a concrete type, so the
/// seam is the mocked <see cref="IMongoCollection{TDocument}"/> underneath it.
/// </summary>
public sealed class MongoDbSubscriberServiceTests
{
    [Fact]
    public async Task Subscriber_ClaimsDispatchesThenWaitsOnTheEmptyQueue()
    {
        var fixture = new Fixture();
        var handled = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        fixture.Ingress
            .Setup(ingress => ingress.HandleWorkerMessageAsync(It.IsAny<string>()))
            .Returns(Task.CompletedTask)
            .Callback(() => handled.TrySetResult());

        // One document available, then an empty queue — so the loop dispatches, comes back round,
        // claims nothing and falls through to the empty-poll wait.
        fixture.QueueDocuments(new MongoTransportMessageDocument
        {
            Id = Guid.NewGuid(),
            Queue = "workers",
            Payload = """{"JobId":"1"}""",
            Attempts = 1
        });

        var subscriber = fixture.WorkerSubscriber();
        await subscriber.StartAsync(CancellationToken.None);
        await handled.Task.WaitAsync(TimeSpan.FromSeconds(30));
        await subscriber.StopAsync(CancellationToken.None);

        fixture.Ingress.Verify(
            ingress => ingress.HandleWorkerMessageAsync("""{"JobId":"1"}"""),
            Times.AtLeastOnce);
    }

    /// <summary>
    /// Regression (fixpoint round 2, S9#1): the worker subscriber kept claiming after host stop
    /// began — ApplicationStopping fires before any hosted service stops, and the worker subscriber
    /// stops last — so it claimed the very wake-ups its own flow hand-overs had just published and
    /// handed them back (an attempt spent, the document locked until its lease lapsed). From
    /// ApplicationStopping on it claims nothing more, not even the rest of the batch in hand, and
    /// parks until its own stop.
    /// </summary>
    [Fact]
    public async Task WorkerSubscriber_StopsClaimingAtHostStop_EvenMidBatch()
    {
        var fixture = new Fixture();
        using var host = new DurableFlowContextTestSupport.StoppingHost();

        // The first document's handler is where host stop begins; the second is the rest of the
        // (two-document) batch.
        var handled = 0;
        fixture.Ingress
            .Setup(ingress => ingress.HandleWorkerMessageAsync(It.IsAny<string>()))
            .Returns(() =>
            {
                if (Interlocked.Increment(ref handled) == 1)
                    host.StopApplication();
                return Task.CompletedTask;
            });
        fixture.QueueDocuments(
            new MongoTransportMessageDocument { Id = Guid.NewGuid(), Queue = "workers", Payload = """{"JobId":"1"}""", Attempts = 1 },
            new MongoTransportMessageDocument { Id = Guid.NewGuid(), Queue = "workers", Payload = """{"JobId":"2"}""", Attempts = 1 });

        var subscriber = fixture.WorkerSubscriber(host);
        await subscriber.StartAsync(CancellationToken.None);
        try
        {
            // Either the park (new) or a second dispatch (old) — whichever comes first decides.
            var deadline = DateTime.UtcNow.AddSeconds(30);
            while (Volatile.Read(ref handled) < 2
                && !fixture.Logger.Messages.Any(message => message.Contains("stopped claiming", StringComparison.Ordinal))
                && DateTime.UtcNow < deadline)
            {
                await Task.Delay(15);
            }

            Assert.Equal(1, Volatile.Read(ref handled));
            Assert.Equal(1, fixture.Claims);
            Assert.Equal(1, fixture.Pending);
            Assert.Contains(fixture.Logger.Messages, message => message.Contains("stopped claiming", StringComparison.Ordinal));
        }
        finally
        {
            await subscriber.StopAsync(CancellationToken.None);
        }

        // The park ends with the subscriber's own stop, and still claims nothing on the way out.
        Assert.Equal(1, fixture.Claims);
    }

    /// <summary>The response subscriber routes on the extracted correlation id rather than the raw payload.</summary>
    [Fact]
    public async Task ResponseSubscriber_RoutesOnTheExtractedCorrelationId()
    {
        var fixture = new Fixture();
        var handled = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        fixture.Ingress
            .Setup(ingress => ingress.HandleResponseMessageAsync(It.IsAny<string>(), It.IsAny<string?>()))
            .Returns(Task.CompletedTask)
            .Callback(() => handled.TrySetResult());

        fixture.QueueDocuments(new MongoTransportMessageDocument
        {
            Id = Guid.NewGuid(),
            Queue = "responses",
            Payload = """{"CorrelationId":"corr-1"}""",
            Headers = new Dictionary<string, string> { ["asyncresponse-correlation-id"] = "corr-1" },
            Attempts = 1
        });

        var subscriber = fixture.ResponseSubscriber();
        await subscriber.StartAsync(CancellationToken.None);
        await handled.Task.WaitAsync(TimeSpan.FromSeconds(30));
        await subscriber.StopAsync(CancellationToken.None);

        fixture.Ingress.Verify(
            ingress => ingress.HandleResponseMessageAsync(It.IsAny<string>(), "corr-1"),
            Times.AtLeastOnce);
    }

    /// <summary>A failing claim is retried with backoff rather than killing the hosted service.</summary>
    [Fact]
    public async Task Subscriber_RetriesWithBackoffWhenTheStoreFails()
    {
        var fixture = new Fixture();
        fixture.RawMessages
            .Setup(collection => collection.FindOneAndUpdateAsync(
                It.IsAny<FilterDefinition<BsonDocument>>(),
                It.IsAny<UpdateDefinition<BsonDocument>>(),
                It.IsAny<FindOneAndUpdateOptions<BsonDocument, BsonDocument>>(),
                It.IsAny<CancellationToken>()))
            .ThrowsAsync(new InvalidOperationException("mongo offline"));

        var subscriber = fixture.WorkerSubscriber();
        await subscriber.StartAsync(CancellationToken.None);
        await fixture.Logger.WaitForAsync("MongoDB subscriber failed for queue", occurrences: 2);
        await subscriber.StopAsync(CancellationToken.None);
    }

    /// <summary>
    /// A server that is not a replica set rejects the change stream outright; the wake loop reports
    /// it once at information level and leaves polling in charge instead of retrying forever.
    /// </summary>
    [Fact]
    public async Task ChangeStreamWake_ReportsAnUnsupportedServerAndLeavesPollingInCharge()
    {
        var fixture = new Fixture(useChangeStreamWake: true);
        fixture.Messages
            .Setup(collection => collection.WatchAsync(
                It.IsAny<PipelineDefinition<ChangeStreamDocument<MongoTransportMessageDocument>, ChangeStreamDocument<MongoTransportMessageDocument>>>(),
                It.IsAny<ChangeStreamOptions>(),
                It.IsAny<CancellationToken>()))
            .ThrowsAsync(ChangeStreamsUnsupported());

        var subscriber = fixture.WorkerSubscriber();
        await subscriber.StartAsync(CancellationToken.None);
        await fixture.Logger.WaitForAsync("MongoDB change streams are unavailable");
        await subscriber.StopAsync(CancellationToken.None);
    }

    /// <summary>Any other change-stream fault degrades quietly to polling.</summary>
    [Fact]
    public async Task ChangeStreamWake_DegradesToPollingOnAnyOtherFault()
    {
        var fixture = new Fixture(useChangeStreamWake: true);
        fixture.Messages
            .Setup(collection => collection.WatchAsync(
                It.IsAny<PipelineDefinition<ChangeStreamDocument<MongoTransportMessageDocument>, ChangeStreamDocument<MongoTransportMessageDocument>>>(),
                It.IsAny<ChangeStreamOptions>(),
                It.IsAny<CancellationToken>()))
            .ThrowsAsync(new InvalidOperationException("cursor died"));

        var subscriber = fixture.WorkerSubscriber();
        await subscriber.StartAsync(CancellationToken.None);
        await fixture.Logger.WaitForAsync("change-stream wake for queue");
        await subscriber.StopAsync(CancellationToken.None);
    }

    [Fact]
    public async Task WorkerSubscriber_ALoggerThatThrowsOnTheStartedLine_StillClaims()
    {
        // Round 6 (R6-07): the per-attempt "subscriber started" line was unguarded before the first claim.
        var fixture = new Fixture();
        fixture.Logger.ThrowOnMessageContaining = "MongoDB subscriber started";

        var subscriber = fixture.WorkerSubscriber();
        await subscriber.StartAsync(CancellationToken.None);
        try
        {
            await fixture.ClaimAttempted.Task.WaitAsync(TimeSpan.FromSeconds(30));
        }
        finally
        {
            await subscriber.StopAsync(CancellationToken.None);
        }
    }

    /// <summary>
    /// Fixpoint r2 precommit J7: the wake loop's retry warning ran unguarded, so a logging provider
    /// that throws ended the loop at its first fault — the subscriber stayed poll-only for the rest
    /// of the process's uptime. Red on the old code: the change stream was never re-opened.
    /// </summary>
    [Fact]
    public async Task ChangeStreamWake_ALoggerThatThrowsOnTheRetryWarning_KeepsReopeningTheStream()
    {
        var fixture = new Fixture(useChangeStreamWake: true);
        fixture.Logger.ThrowOnMessageContaining = "change-stream wake for queue";
        var watches = 0;
        var reopened = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        fixture.Messages
            .Setup(collection => collection.WatchAsync(
                It.IsAny<PipelineDefinition<ChangeStreamDocument<MongoTransportMessageDocument>, ChangeStreamDocument<MongoTransportMessageDocument>>>(),
                It.IsAny<ChangeStreamOptions>(),
                It.IsAny<CancellationToken>()))
            .Returns(() =>
            {
                if (Interlocked.Increment(ref watches) >= 2)
                    reopened.TrySetResult();
                return Task.FromException<IChangeStreamCursor<ChangeStreamDocument<MongoTransportMessageDocument>>>(new InvalidOperationException("cursor died"));
            });

        var subscriber = fixture.WorkerSubscriber();
        await subscriber.StartAsync(CancellationToken.None);
        await reopened.Task.WaitAsync(TimeSpan.FromSeconds(30));
        await subscriber.StopAsync(CancellationToken.None);
    }

    /// <summary>
    /// A change-stream notification wakes the claim loop, which is the whole point of the wake: the
    /// subscriber picks the document up without waiting out the empty-poll delay.
    /// </summary>
    [Fact]
    public async Task ChangeStreamWake_SignalsTheClaimLoop()
    {
        // A poll delay far longer than the test's patience: only the wake signal can deliver in time.
        var fixture = new Fixture(useChangeStreamWake: true, emptyPollDelay: TimeSpan.FromMinutes(10));
        var handled = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        fixture.Ingress
            .Setup(ingress => ingress.HandleWorkerMessageAsync(It.IsAny<string>()))
            .Returns(Task.CompletedTask)
            .Callback(() => handled.TrySetResult());

        var cursor = new FakeChangeStreamCursor();
        fixture.Messages
            .Setup(collection => collection.WatchAsync(
                It.IsAny<PipelineDefinition<ChangeStreamDocument<MongoTransportMessageDocument>, ChangeStreamDocument<MongoTransportMessageDocument>>>(),
                It.IsAny<ChangeStreamOptions>(),
                It.IsAny<CancellationToken>()))
            .ReturnsAsync(cursor);

        var subscriber = fixture.WorkerSubscriber();
        await subscriber.StartAsync(CancellationToken.None);

        // The first claim finds the queue empty, and so does the one that an opened stream asks for. After them
        // the loop is parked, and only the notification can bring it back.
        await cursor.Read.WaitAsync(TimeSpan.FromSeconds(30));
        await fixture.WaitForClaimsAsync(2);
        fixture.QueueDocuments(new MongoTransportMessageDocument
        {
            Id = Guid.NewGuid(),
            Queue = "workers",
            Payload = """{"JobId":"2"}""",
            Attempts = 1
        });
        cursor.Notify();

        await handled.Task.WaitAsync(TimeSpan.FromSeconds(30));
        await subscriber.StopAsync(CancellationToken.None);
    }

    /// <summary>Stopping before any work arrives takes the cancellation exit, not the retry path.</summary>
    [Fact]
    public async Task Subscriber_StopsCleanlyWhileWaitingOnAnEmptyQueue()
    {
        var fixture = new Fixture(emptyPollDelay: TimeSpan.FromMinutes(10));
        var subscriber = fixture.WorkerSubscriber();
        await subscriber.StartAsync(CancellationToken.None);
        await fixture.ClaimAttempted.Task.WaitAsync(TimeSpan.FromSeconds(30));
        await subscriber.StopAsync(CancellationToken.None).WaitAsync(TimeSpan.FromSeconds(30)); // far below the poll delay
        Assert.True(subscriber.ExecuteTask!.IsCompletedSuccessfully); // StopAsync does not report a fault
    }

    /// <summary>
    /// A claim already in flight when the host stops throws <see cref="OperationCanceledException"/>
    /// from the driver; that is a shutdown, not a fault, so it exits without arming the retry.
    /// </summary>
    [Fact]
    public async Task Subscriber_TreatsACancelledClaimAsShutdownRatherThanFailure()
    {
        var fixture = new Fixture(honourClaimCancellation: true);
        var subscriber = fixture.WorkerSubscriber();
        await subscriber.StartAsync(CancellationToken.None);
        await fixture.ClaimAttempted.Task.WaitAsync(TimeSpan.FromSeconds(30));
        await subscriber.StopAsync(CancellationToken.None);

        Assert.DoesNotContain(fixture.Logger.Messages, message => message.Contains("subscriber failed", StringComparison.Ordinal));
    }

    /// <summary>
    /// A wake loop that will not come back stops being waited on after
    /// <see cref="MongoDbAsyncResponseTransportOptions.ShutdownTimeout"/>, so shutdown cannot hang on it.
    /// Its wait for the stream ends with the stop; what can still take long is closing the cursor, for which
    /// the driver allows itself 10 s on a connection that does not answer.
    /// </summary>
    [Fact]
    public async Task ChangeStreamWake_IsAbandonedWhenItOutlastsTheShutdownTimeout()
    {
        var fixture = new Fixture(useChangeStreamWake: true);
        var cursor = new FakeChangeStreamCursor(hangsInDispose: true);
        fixture.Messages
            .Setup(collection => collection.WatchAsync(
                It.IsAny<PipelineDefinition<ChangeStreamDocument<MongoTransportMessageDocument>, ChangeStreamDocument<MongoTransportMessageDocument>>>(),
                It.IsAny<ChangeStreamOptions>(),
                It.IsAny<CancellationToken>()))
            .ReturnsAsync(cursor);

        // The first claim says nothing about the stream: the wake loop opens it on its own time.
        var subscriber = fixture.WorkerSubscriber();
        await subscriber.StartAsync(CancellationToken.None);
        await cursor.Read.WaitAsync(TimeSpan.FromSeconds(30));

        // Returns although the wake loop cannot have ended, since it ends by closing the cursor and that hangs
        // until the release below: the wait timed out and was swallowed.
        await subscriber.StopAsync(CancellationToken.None).WaitAsync(TimeSpan.FromSeconds(20));
        await cursor.Closing.WaitAsync(TimeSpan.FromSeconds(30));
        cursor.Release();
    }

    /// <summary>A change stream that simply ends is closed, and the wake loop opens the next one.</summary>
    [Fact]
    public async Task ChangeStreamWake_ReturnsWhenTheStreamEnds()
    {
        var fixture = new Fixture(useChangeStreamWake: true);
        var cursor = new FakeChangeStreamCursor();
        var next = new FakeChangeStreamCursor();
        fixture.Messages
            .SetupSequence(collection => collection.WatchAsync(
                It.IsAny<PipelineDefinition<ChangeStreamDocument<MongoTransportMessageDocument>, ChangeStreamDocument<MongoTransportMessageDocument>>>(),
                It.IsAny<ChangeStreamOptions>(),
                It.IsAny<CancellationToken>()))
            .ReturnsAsync(cursor)
            .ReturnsAsync(next);

        var subscriber = fixture.WorkerSubscriber();
        await subscriber.StartAsync(CancellationToken.None);
        await cursor.Read.WaitAsync(TimeSpan.FromSeconds(30));
        cursor.EndStream();
        await next.Read.WaitAsync(TimeSpan.FromSeconds(30));
        Assert.True(cursor.Closing.IsCompleted);

        await subscriber.StopAsync(CancellationToken.None);
        Assert.True(subscriber.ExecuteTask!.IsCompletedSuccessfully);
    }

    /// <summary>The server's "not a replica set" rejection, as the driver surfaces it.</summary>
    private static MongoCommandException ChangeStreamsUnsupported()
        => new(
            new ConnectionId(new ServerId(new ClusterId(), new DnsEndPoint("localhost", 27017))),
            "aggregate",
            new BsonDocument(),
            new BsonDocument { ["ok"] = 0, ["code"] = 40573, ["errmsg"] = "unsupported" });

    // ---------------------------------------------------------------------------------------

    private sealed class Fixture
    {
        private readonly IOptions<MongoDbAsyncResponseTransportOptions> _options;
        private readonly MongoDbTransportStore _store;
        private readonly Queue<MongoTransportMessageDocument> _pending = new();
        private readonly object _gate = new();

        public Fixture(
            bool useChangeStreamWake = false,
            TimeSpan? emptyPollDelay = null,
            bool honourClaimCancellation = false)
        {
            _options = Options.Create(new MongoDbAsyncResponseTransportOptions
            {
                // Index creation would need a whole second mock surface and is covered elsewhere.
                AutoCreateIndexes = false,
                UseChangeStreamWake = useChangeStreamWake,
                WorkerQueue = "workers",
                ResponseQueue = "responses",
                ShutdownTimeout = TimeSpan.FromSeconds(1),
                SubscriberRetryBaseDelay = TimeSpan.FromMilliseconds(5),
                SubscriberRetryMaxDelay = TimeSpan.FromMilliseconds(20),
                WorkerSubscriber = { BatchSize = 2, EmptyPollDelay = emptyPollDelay ?? TimeSpan.FromMilliseconds(10) },
                ResponseSubscriber = { BatchSize = 2, EmptyPollDelay = emptyPollDelay ?? TimeSpan.FromMilliseconds(10) }
            });

            Database
                .Setup(database => database.GetCollection<MongoTransportMessageDocument>(
                    It.IsAny<string>(), It.IsAny<MongoCollectionSettings>()))
                .Returns(Messages.Object);

            // The claim (through the store's untyped handle): hand back the next queued document,
            // or null for "queue empty". With honourClaimCancellation it also throws on a cancelled
            // token, as the real driver does.
            RawMessages
                .Setup(collection => collection.FindOneAndUpdateAsync(
                    It.IsAny<FilterDefinition<BsonDocument>>(),
                    It.IsAny<UpdateDefinition<BsonDocument>>(),
                    It.IsAny<FindOneAndUpdateOptions<BsonDocument, BsonDocument>>(),
                    It.IsAny<CancellationToken>()))
                .Returns((
                    FilterDefinition<BsonDocument> _,
                    UpdateDefinition<BsonDocument> __,
                    FindOneAndUpdateOptions<BsonDocument, BsonDocument> ___,
                    CancellationToken cancellationToken) =>
                {
                    Interlocked.Increment(ref _claims);
                    ClaimAttempted.TrySetResult();
                    if (honourClaimCancellation)
                    {
                        // Park until shutdown so the cancellation lands mid-claim.
                        cancellationToken.WaitHandle.WaitOne(TimeSpan.FromSeconds(30));
                        cancellationToken.ThrowIfCancellationRequested();
                    }

                    lock (_gate)
                    {
                        // The driver's FindOneAndUpdateAsync return is non-null-annotated, but a
                        // null document IS the real empty-queue result — forgive it deliberately
                        // instead of widening the mock signature (which trips CS8619).
                        return Task.FromResult(_pending.Count > 0 ? _pending.Dequeue().ToBsonDocument() : null!);
                    }
                });

            // Acks delete the document; nothing else in these tests inspects the result.
            Messages
                .Setup(collection => collection.DeleteOneAsync(
                    It.IsAny<FilterDefinition<MongoTransportMessageDocument>>(), It.IsAny<CancellationToken>()))
                .ReturnsAsync(new DeleteResult.Acknowledged(1));

            Database.WithTestNamespace();
            // After WithTestNamespace: this name-specific setup overrides its BsonDocument catch-all.
            Database
                .Setup(database => database.GetCollection<BsonDocument>(_options.Value.MessageCollection, It.IsAny<MongoCollectionSettings>()))
                .Returns(RawMessages.Object);
            _store = new MongoDbTransportStore(Database.Object, _options);
        }

        public Mock<IMongoDatabase> Database { get; } = new(MockBehavior.Loose);
        public Mock<IMongoCollection<MongoTransportMessageDocument>> Messages { get; } = new Mock<IMongoCollection<MongoTransportMessageDocument>>(MockBehavior.Loose).SelfPinning();
        public Mock<IMongoCollection<BsonDocument>> RawMessages { get; } = new Mock<IMongoCollection<BsonDocument>>(MockBehavior.Loose).SelfPinning();
        public Mock<IAsyncResponseIngress> Ingress { get; } = new();
        public CollectingLogger Logger { get; } = new();

        /// <summary>
        /// Completes once the claim loop has reached the store, so a test can act after the first sweep. The wake
        /// loop runs beside it: for the stream there is <see cref="FakeChangeStreamCursor.Read"/>.
        /// </summary>
        public TaskCompletionSource ClaimAttempted { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        private int _claims;

        /// <summary>How many claims (<c>findOneAndUpdate</c> calls) the loop has issued.</summary>
        public int Claims => Volatile.Read(ref _claims);

        public async Task WaitForClaimsAsync(int count)
        {
            var deadline = DateTime.UtcNow.AddSeconds(30);
            while (Claims < count)
            {
                Assert.True(DateTime.UtcNow < deadline, $"Only {Claims} of {count} claims were made.");
                await Task.Delay(5);
            }
        }

        /// <summary>How many queued documents no claim has taken yet.</summary>
        public int Pending
        {
            get { lock (_gate) return _pending.Count; }
        }

        public void QueueDocuments(params MongoTransportMessageDocument[] documents)
        {
            lock (_gate)
            {
                foreach (var document in documents)
                    _pending.Enqueue(document);
            }
        }

        public MongoDbWorkerSubscriber WorkerSubscriber(Microsoft.Extensions.Hosting.IHostApplicationLifetime? hostLifetime = null)
            => new(_options, _store, Ingress.Object, Logger.For<MongoDbWorkerSubscriber>(), hostLifetime);

        public MongoDbResponseIngressSubscriber ResponseSubscriber()
            => new(_options, _store, Ingress.Object, Logger.For<MongoDbResponseIngressSubscriber>());
    }

    /// <summary>
    /// A change-stream cursor driven by the test: <see cref="Notify"/> yields a batch,
    /// <see cref="EndStream"/> ends it, and <c>hangsInDispose</c> models a stream that will not
    /// be closed until <see cref="Release"/>.
    /// </summary>
    private sealed class FakeChangeStreamCursor(bool hangsInDispose = false)
        : IChangeStreamCursor<ChangeStreamDocument<MongoTransportMessageDocument>>
    {
        private readonly SemaphoreSlim _batches = new(0);
        private readonly ManualResetEventSlim _released = new();
        private readonly TaskCompletionSource _read = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private readonly TaskCompletionSource _closing = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private volatile bool _disposed;
        private volatile bool _ended;

        /// <summary>Completes once the wake loop asks this stream for a batch.</summary>
        public Task Read => _read.Task;

        /// <summary>Completes once the wake loop begins to close this stream.</summary>
        public Task Closing => _closing.Task;

        public IEnumerable<ChangeStreamDocument<MongoTransportMessageDocument>> Current { get; private set; } = [];

        public void Notify() => _batches.Release();

        /// <summary>Ends the stream, so the wake loop's MoveNext returns false.</summary>
        public void EndStream()
        {
            _ended = true;
            _batches.Release();
        }

        /// <summary>Lets a hanging <see cref="Dispose"/> return so the test process can settle.</summary>
        public void Release() => _released.Set();

        public async Task<bool> MoveNextAsync(CancellationToken cancellationToken = default)
        {
            _read.TrySetResult();
            await _batches.WaitAsync(cancellationToken).ConfigureAwait(false);
            if (_disposed || _ended)
                return false;

            // One insert event per batch is all the wake loop needs. The wake reads the raw event
            // (r2 GS3#4: a delayed insert's available_at against its clusterTime); one carrying
            // neither is claimable on arrival, so it wakes.
            Current = [new ChangeStreamDocument<MongoTransportMessageDocument>(
                new BsonDocument("operationType", "insert"),
                MongoDB.Bson.Serialization.BsonSerializer.LookupSerializer<MongoTransportMessageDocument>())];
            return true;
        }

        public bool MoveNext(CancellationToken cancellationToken = default)
            => MoveNextAsync(cancellationToken).GetAwaiter().GetResult();

        // Resume tokens only matter to a cursor that reconnects; this one is driven by the test.
        public BsonDocument GetResumeToken() => new();

        public void Dispose()
        {
            _disposed = true;
            _batches.Release();
            _closing.TrySetResult();
            if (hangsInDispose)
                _released.Wait(TimeSpan.FromSeconds(30));
        }
    }

}
