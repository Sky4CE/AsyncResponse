using AsyncResponse.Conformance;
using AsyncResponse.Transports.MongoDB;
using AsyncResponse.Transports.PostgreSQL;
using AsyncResponse.Transports.SqlServer;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using MongoDB.Bson;
using MongoDB.Driver;
using Npgsql;
using System.Collections.Concurrent;
using System.Diagnostics;
using System.Globalization;
using System.Text.RegularExpressions;
using Xunit;

namespace AsyncResponse.IntegrationTests;

/// <summary>
/// The database transports against real servers: a flow that waits beside other jobs, rows somebody else has
/// written, a claim behind a lock, an outage while a subscriber stops or a dead letter is written, a former
/// primary, and what a remote responder may do with and without the policies in the documentation.
/// </summary>
[Collection(DataCollection.Name)]
[Trait(Batches.Trait, Batches.Data)]
public sealed class Round70DbTransportIntegrationTests(DataBatchFixture fixture)
{
    private const string PostgreSql = "postgresql";
    private const string SqlServer = "sqlserver";
    private const string MongoDb = "mongodb";

    /// <summary>For logins that exist while one test runs.</summary>
    private const string Password = "For-1-test-only";

    private static readonly TimeSpan HangGuard = TimeSpan.FromSeconds(30);

    // ---------------------------------------------------------------- a flow that waits

    /// <summary>
    /// With default options one replica runs one job at a time. A flow that waits for its answer does not keep the
    /// next one from starting. On code without places the second flow asks only once the first one has its answer.
    /// </summary>
    [Theory]
    [InlineData(PostgreSql)]
    [InlineData(SqlServer)]
    [InlineData(MongoDb)]
    public async Task AFlowThatWaitsForItsAnswer_LetsTheNextOneRun(string provider)
    {
        await using var queue = new TestQueue(provider, fixture);
        var remote = new Remote();
        var application = Host.CreateApplicationBuilder(new HostApplicationBuilderSettings { DisableDefaults = true });
        application.Services.AddSingleton(remote);
        var builder = application.Services.AddAsyncResponse();
        builder.WithInMemoryChannel();
        queue.AddTransport(builder, application.Services);
        builder.WithInMemoryDurableFlows().WithDurableFlow<AskingFlow, AskingInput>();
        using var host = application.Build();
        await host.StartAsync();
        try
        {
            var flows = host.Services.GetRequiredService<IDurableFlows>();
            var publisher = host.Services.GetRequiredService<IAsyncResponsePublisher>();

            var first = await flows.StartAsync<AskingFlow, AskingInput>(new AskingInput("first"));
            var firstQuestion = await remote.QuestionAsync("first").WaitAsync(HangGuard);
            var second = await flows.StartAsync<AskingFlow, AskingInput>(new AskingInput("second"));
            var secondQuestion = await remote.QuestionAsync("second").WaitAsync(HangGuard);

            await publisher.SetResponse(new Answer(), secondQuestion);
            await publisher.SetResponse(new Answer(), firstQuestion);
            foreach (var flow in new[] { first, second })
                await EventuallyAsync(async () => (await flows.GetStateAsync(flow))?.Status == FlowRunStatus.Succeeded);
        }
        finally
        {
            await host.StopAsync();
        }
    }

    /// <summary>
    /// What the server has in the row of a flow. While the flow waits its delivery is no attempt, and the row is out of the
    /// claims' way, at the end of its lease. When the flow goes on it is an attempt again.
    /// </summary>
    [Theory]
    [InlineData(PostgreSql)]
    [InlineData(SqlServer)]
    [InlineData(MongoDb)]
    public async Task TheRowOfAFlow_SaysWhetherItOnlyWaits(string provider)
    {
        await using var queue = new TestQueue(provider, fixture);
        await queue.CreateAsync();
        await queue.InsertAsync("flow", attempts: 1);
        var answer = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var goesOn = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var over = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var worker = queue.CreateWorker(new DelegateIngress(async _ =>
        {
            var slot = DeliverySlot.Current!;
            slot.Leave();
            await answer.Task;
            await slot.ReturnAsync(CancellationToken.None);
            goesOn.TrySetResult();
            await over.Task;
        }));

        await worker.StartAsync(CancellationToken.None);
        try
        {
            await EventuallyAsync(async () => await queue.RowAsync() == (1, true));
            answer.SetResult();
            await goesOn.Task.WaitAsync(HangGuard);
            Assert.Equal(2, (await queue.RowAsync()).Attempts);
            over.SetResult();
            await EventuallyAsync(async () => await queue.CountAsync("worker") == 0);
        }
        finally
        {
            over.TrySetResult();
            answer.TrySetResult();
            await worker.StopAsync(CancellationToken.None);
        }
    }

    /// <summary>
    /// After an outage a claim leaves out the rows that this host has in hand, and what a claim has taken for nobody
    /// goes back without an attempt.
    /// </summary>
    [Theory]
    [InlineData(PostgreSql)]
    [InlineData(SqlServer)]
    [InlineData(MongoDb)]
    public async Task AClaim_LeavesOutTheRowsInHand(string provider)
    {
        await using var queue = new TestQueue(provider, fixture);
        await queue.CreateAsync();
        var inHand = new[] { await queue.InsertAsync("in hand", attempts: 0), Guid.NewGuid() };

        Assert.Null(await queue.ClaimAsync(inHand));
        var other = await queue.InsertAsync("other", attempts: 0);
        Assert.Equal("other", await queue.ClaimAsync(inHand));
        Assert.Null(await queue.ClaimAsync([.. inHand, other]));
        Assert.Equal("in hand", await queue.ClaimAsync(null));
    }

    // ---------------------------------------------------------------- rows that somebody else has written

    /// <summary>
    /// Whoever may insert rows chooses their attempt count. The largest one is past any cap: its row is dead-lettered
    /// unrun, and the queue goes on. A negative one counts as none, so its job gets as many attempts as any other. On
    /// code that just adds one, the first row fails every claim of the queue, and the third is never run.
    /// </summary>
    [Theory]
    [InlineData(PostgreSql)]
    [InlineData(SqlServer)]
    [InlineData(MongoDb)]
    public async Task ARowWithAMadeUpAttemptCount_DoesNotStopTheQueue(string provider)
    {
        await using var queue = new TestQueue(provider, fixture);
        await queue.CreateAsync();
        await queue.InsertAsync("largest", attempts: int.MaxValue);
        await queue.InsertAsync("negative", attempts: -7);
        await queue.InsertAsync("ordinary", attempts: 0);
        var runs = new ConcurrentQueue<string>();
        var worker = queue.CreateWorker(new DelegateIngress(job =>
        {
            runs.Enqueue(job);
            return job == "negative" ? throw new InvalidOperationException("fails every time") : Task.CompletedTask;
        }));

        await worker.StartAsync(CancellationToken.None);
        try
        {
            await EventuallyAsync(async () => await queue.CountAsync("deadletter") == 2 && await queue.CountAsync("worker") == 0);
        }
        finally
        {
            await worker.StopAsync(CancellationToken.None);
        }

        Assert.Equal(1, runs.Count(static job => job == "ordinary"));
        Assert.Equal(TestQueue.MaxDeliveryAttempts, runs.Count(static job => job == "negative"));
        Assert.DoesNotContain("largest", runs);
    }

    // ---------------------------------------------------------------- a claim behind a lock

    /// <summary>
    /// The lease counts from the moment the server began with the claim. One that waited behind a lock for more than a
    /// third of it is renewed before the job is handed out, so the job starts with nearly the whole lease ahead of it.
    /// On code that does not look at that, 7 of its 13 seconds are gone.
    /// </summary>
    [Theory]
    [InlineData(PostgreSql)]
    [InlineData(SqlServer)]
    public async Task AClaimThatWaitedBehindALock_StartsItsJobWithAFreshLease(string provider)
    {
        var lease = TimeSpan.FromSeconds(13);
        await using var queue = new TestQueue(provider, fixture);
        await queue.CreateAsync();
        await queue.InsertAsync("job", attempts: 0);
        // The store's first use reads the table's definition, which waits for the lock as well. That is done before it.
        var claimJob = await queue.CreateClaimAsync(lease);

        Task claim;
        await using (await queue.LockTheTableAsync())
        {
            claim = claimJob();
            await EventuallyAsync(queue.ClaimWaitsForALockAsync);
            await Task.Delay(TimeSpan.FromSeconds(7));
        }

        await claim.WaitAsync(HangGuard);
        Assert.InRange(await queue.LeaseLeftAsync(), TimeSpan.FromSeconds(9), lease);
    }

    // ---------------------------------------------------------------- outages

    /// <summary>
    /// The connection goes silent while the subscriber polls. The stop waits for no driver: five seconds at most for
    /// the LISTEN connection, and nothing else. On code that awaits the claim it takes 27 to 57 seconds.
    /// </summary>
    [Theory]
    [InlineData(PostgreSql)]
    [InlineData(SqlServer)]
    public async Task AStopDuringASilentOutage_IsOverInSeconds(string provider)
    {
        await using var queue = new TestQueue(provider, fixture, behindProxy: true);
        await queue.CreateAsync();
        await queue.InsertAsync("job", attempts: 0);
        var ran = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var worker = queue.CreateWorker(new DelegateIngress(_ =>
        {
            ran.TrySetResult();
            return Task.CompletedTask;
        }));
        await worker.StartAsync(CancellationToken.None);
        await ran.Task.WaitAsync(HangGuard);
        await EventuallyAsync(async () => await queue.CountAsync("worker") == 0);

        queue.Proxy!.Freeze();
        await Task.Delay(TimeSpan.FromSeconds(1)); // four polls: one of them is on its way now
        var clock = Stopwatch.StartNew();
        await Task.Run(() => worker.StopAsync(CancellationToken.None)).WaitAsync(TimeSpan.FromSeconds(90));
        await worker.ExecuteTask!.WaitAsync(TimeSpan.FromSeconds(90));

        Assert.InRange(clock.Elapsed, TimeSpan.Zero, TimeSpan.FromSeconds(12));
    }

    /// <summary>
    /// The database goes away while a job runs that has been acknowledged already, and that fails the job. Its copy
    /// is written once the database is back after four seconds, once. On code that tries three times within a
    /// fraction of a second there is no copy.
    /// </summary>
    [Theory]
    [InlineData(PostgreSql)]
    [InlineData(SqlServer)]
    public async Task TheDeadLetterCopy_OfAnEarlyAckedJob_OutlastsAnOutage(string provider)
    {
        await using var queue = new TestQueue(provider, fixture, behindProxy: true, earlyAck: true);
        await queue.CreateAsync();
        await queue.InsertAsync("job", attempts: 0);
        var worker = queue.CreateWorker(new DelegateIngress(async _ =>
        {
            await EventuallyAsync(async () => await queue.CountAsync("worker") == 0); // the early ACK is through
            queue.Proxy!.Cut();
            throw new InvalidOperationException("the database is away");
        }));

        await worker.StartAsync(CancellationToken.None);
        try
        {
            await EventuallyAsync(() => Task.FromResult(queue.Proxy!.IsCut));
            await Task.Delay(TimeSpan.FromSeconds(4));
            queue.Proxy!.Restore();
            await EventuallyAsync(async () => await queue.CountAsync("deadletter") > 0);
        }
        finally
        {
            queue.Proxy!.Restore();
            await worker.StopAsync(CancellationToken.None);
        }

        Assert.Equal(1, await queue.CountAsync("deadletter"));
    }

    // ---------------------------------------------------------------- a former primary

    /// <summary>
    /// One server plays both parts: a session that began while its role was read-only stays read-only for life, like one
    /// that leads to a former primary, and new sessions take writes as soon as the role does, as they do once the
    /// address has moved. On code that keeps the pool, the job does not run until the connections have grown old, an
    /// hour later.
    /// </summary>
    [Fact]
    public async Task PostgreSql_PooledConnectionsToAFormerPrimary_AreGivenUp()
    {
        await using var queue = new TestQueue(PostgreSql, fixture);
        await queue.CreateAsync();
        var role = await queue.CreateApplicationLoginAsync();
        await queue.ExecuteAsync($"""ALTER ROLE "{role}" SET default_transaction_read_only = on;""");
        await using var dataSource = NpgsqlDataSource.Create(queue.As(role));
        using var store = new PostgreSqlTransportStore(dataSource, Options.Create(queue.PostgreSqlOptions));
        var ran = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var log = new RefusalLogger<PostgreSqlWorkerSubscriber>();
        using var worker = new PostgreSqlWorkerSubscriber(
            Options.Create(queue.PostgreSqlOptions),
            store,
            new DelegateIngress(_ =>
            {
                ran.TrySetResult();
                return Task.CompletedTask;
            }),
            log);

        await worker.StartAsync(CancellationToken.None);
        try
        {
            await log.Refused.WaitAsync(HangGuard);
            await queue.ExecuteAsync($"""ALTER ROLE "{role}" RESET default_transaction_read_only;""");
            await queue.InsertAsync("job", attempts: 0);

            await ran.Task.WaitAsync(HangGuard);
        }
        finally
        {
            await worker.StopAsync(CancellationToken.None);
        }
    }

    /// <summary>
    /// SQL Server refuses a write only when there is a row to change. A former primary that lags behind does not have
    /// the row of a claim, so without the question whether it may say so, the ACK of a finished job counts as done and
    /// the job runs again. And an idle subscriber would believe for ever that nothing is due.
    /// </summary>
    [Fact]
    public async Task SqlServer_AReadOnlyDatabase_IsNotBelievedAboutARowItDoesNotHave()
    {
        var database = $"ar_readonly_{Guid.NewGuid():N}";
        await ExecuteSqlServerAsync($"CREATE DATABASE [{database}];");
        try
        {
            var address = new SqlConnectionStringBuilder(fixture.SqlServerConnectionString) { InitialCatalog = database }.ConnectionString;
            using var store = new SqlServerTransportStore(Options.Create(new SqlServerAsyncResponseTransportOptions { ConnectionString = address, PublishMaxAttempts = 1 }));
            for (var job = 0; job < 4; job++)
                await store.PublishAsync(Guid.NewGuid(), "worker", "{}", null, CancellationToken.None);
            var claims = new List<SqlServerTransportDelivery>();
            for (var job = 0; job < 4; job++)
                claims.Add((await store.TryClaimAsync("worker", TimeSpan.FromMinutes(5), CancellationToken.None))!);
            Assert.Null(await store.TryClaimAsync("worker", TimeSpan.FromMinutes(5), CancellationToken.None));
            await ExecuteSqlServerAsync($"DELETE FROM [{database}].dbo.asyncresponse_transport_messages;");

            await ExecuteSqlServerAsync($"ALTER DATABASE [{database}] SET READ_ONLY WITH ROLLBACK IMMEDIATE;");
            ForgetConnections(address);
            await Assert.ThrowsAsync<ReadOnlyServerException>(() => claims[0].AckAsync().AsTask());
            await Assert.ThrowsAsync<ReadOnlyServerException>(() => claims[1].NakAsync(TimeSpan.Zero).AsTask());
            await Assert.ThrowsAsync<ReadOnlyServerException>(() => claims[2].RenewAsync(CancellationToken.None).AsTask());
            Assert.False(await claims[3].DeadLetterAsync(new InvalidOperationException("handler failed"), true, CancellationToken.None));
            await Assert.ThrowsAsync<ReadOnlyServerException>(() => store.TryClaimAsync("worker", TimeSpan.FromMinutes(5), CancellationToken.None));
            var refused = await Assert.ThrowsAsync<SqlException>(() => store.PublishAsync(Guid.NewGuid(), "worker", "{}", null, CancellationToken.None));
            Assert.Equal(3906, refused.Number);

            // One that may say so is believed: the rows are gone.
            await ExecuteSqlServerAsync($"ALTER DATABASE [{database}] SET READ_WRITE WITH ROLLBACK IMMEDIATE;");
            ForgetConnections(address);
            await claims[0].AckAsync();
            await claims[1].NakAsync(TimeSpan.Zero);
            Assert.False(await claims[2].RenewAsync(CancellationToken.None));
            Assert.False(await claims[3].DeadLetterAsync(new InvalidOperationException("handler failed"), true, CancellationToken.None));
        }
        finally
        {
            await ExecuteSqlServerAsync($"ALTER DATABASE [{database}] SET SINGLE_USER WITH ROLLBACK IMMEDIATE; DROP DATABASE [{database}];");
        }

        // The sessions of the store's pool were ended with the change of the database.
        static void ForgetConnections(string address)
        {
            foreach (var pool in SqlServerTransportStore.PoolsOf(address))
            {
                using var connection = new SqlConnection(pool);
                SqlConnection.ClearPool(connection);
            }
        }
    }

    // ---------------------------------------------------------------- the rights of a remote responder

    /// <summary>
    /// The statements in docs/postgresql.md, as they stand there. The rights alone let a responder insert a job; with
    /// the policies it can insert responses and nothing else, and the application notices no difference.
    /// </summary>
    [Fact]
    public async Task PostgreSql_WithTheDocumentedPolicies_AResponderCanOnlyAnswer()
    {
        await using var queue = new TestQueue(PostgreSql, fixture);
        await queue.CreateAsync();
        var application = await queue.CreateApplicationLoginAsync();
        var responder = queue.LoginName("rsp");
        var script = DocumentedScript("postgresql.md", "CREATE ROLE responder LOGIN")
            .Replace("public.", $"\"{queue.Name}\".", StringComparison.Ordinal)
            .Replace("SCHEMA public", $"SCHEMA \"{queue.Name}\"", StringComparison.Ordinal)
            .Replace("choose-one", Password, StringComparison.Ordinal);
        script = Regex.Replace(Regex.Replace(script, @"\bresponder\b", $"\"{responder}\""), @"\bapp_user\b", $"\"{application}\"");
        var policies = script.IndexOf("BEGIN;", StringComparison.Ordinal);
        await using var remote = NpgsqlDataSource.Create(queue.As(responder));

        await queue.ExecuteAsync(script[..policies]);
        await AnswerAsync("worker");
        Assert.Equal(1, await queue.CountAsync("worker")); // the right to answer is the right to run jobs
        await queue.ExecuteAsync(script[policies..]);

        var refused = await Assert.ThrowsAsync<PostgresException>(() => AnswerAsync("worker"));
        Assert.Contains("row-level security", refused.MessageText, StringComparison.Ordinal);
        Assert.Equal(PostgresErrorCodes.InsufficientPrivilege, (await Assert.ThrowsAsync<PostgresException>(() => AnswerAsync("response", ", attempts", ", 1"))).SqlState);
        Assert.Equal(PostgresErrorCodes.InsufficientPrivilege, (await Assert.ThrowsAsync<PostgresException>(() => ExecuteAsync(remote, $"SELECT * FROM {queue.Table};"))).SqlState);
        var id = Guid.NewGuid();
        await AnswerAsync("response", id: id);
        await AnswerAsync("response", id: id, suffix: " ON CONFLICT DO NOTHING");
        await ExecuteAsync(remote, $"NOTIFY \"{queue.PostgreSqlOptions.NotificationChannel}\", 'response';");
        Assert.Equal(1, await queue.CountAsync("response"));

        // The application is not the owner of the table, so the policies apply to it.
        await using var dataSource = NpgsqlDataSource.Create(queue.As(application));
        using var store = new PostgreSqlTransportStore(dataSource, Options.Create(queue.PostgreSqlOptions));
        await RunThroughAsync(
            (name, payload) => store.PublishAsync(Guid.NewGuid(), name, payload, null, CancellationToken.None),
            async name => await store.TryClaimAsync(name, TimeSpan.FromMinutes(5), CancellationToken.None) is { } claim
                ? new Claim(claim.Payload, claim.AckAsync, claim.NakAsync, claim.RenewAsync, claim.DeadLetterAsync)
                : null,
            queue);

        Task AnswerAsync(string name, string columns = "", string values = "", Guid? id = null, string suffix = "") => ExecuteAsync(
            remote,
            $"INSERT INTO {queue.Table} (id, queue, payload_json, headers_json{columns}) VALUES ('{id ?? Guid.NewGuid()}', '{name}', 'from outside', '{{}}'{values}){suffix};");
    }

    /// <summary>The same for docs/sqlserver.md, with its security policy.</summary>
    [Fact]
    public async Task SqlServer_WithTheDocumentedPolicy_AResponderCanOnlyAnswer()
    {
        await using var queue = new TestQueue(SqlServer, fixture);
        await queue.CreateAsync();
        var application = await queue.CreateApplicationLoginAsync();
        var responder = queue.LoginName("rsp");
        var script = DocumentedScript("sqlserver.md", "CREATE LOGIN responder")
            .Replace("dbo.", $"[{queue.Name}].", StringComparison.Ordinal)
            .Replace("choose-one", Password, StringComparison.Ordinal);
        script = Regex.Replace(Regex.Replace(script, @"\bresponder\b", responder), @"\bapp_user\b", application);
        var batches = Regex.Split(script, @"^GO\s*$", RegexOptions.Multiline);
        Assert.Equal(3, batches.Length);

        await queue.ExecuteAsync(batches[0]);
        await AnswerAsync("worker");
        Assert.Equal(1, await queue.CountAsync("worker")); // the right to answer is the right to run jobs
        await queue.ExecuteAsync(batches[1]);
        await queue.ExecuteAsync(batches[2]);

        foreach (var name in new[] { "worker", "deadletter", "response " })
            Assert.Equal(33504, (await Assert.ThrowsAsync<SqlException>(() => AnswerAsync(name))).Number);
        await AnswerAsync("response");
        Assert.Equal(1, await queue.CountAsync("response"));

        using var store = new SqlServerTransportStore(Options.Create(new SqlServerAsyncResponseTransportOptions { ConnectionString = queue.As(application), SchemaName = queue.Name }));
        await RunThroughAsync(
            (name, payload) => store.PublishAsync(Guid.NewGuid(), name, payload, null, CancellationToken.None),
            async name => await store.TryClaimAsync(name, TimeSpan.FromMinutes(5), CancellationToken.None) is { } claim
                ? new Claim(claim.Payload, claim.AckAsync, claim.NakAsync, claim.RenewAsync, claim.DeadLetterAsync)
                : null,
            queue);

        Task AnswerAsync(string name) => ExecuteSqlServerAsync(
            $"INSERT INTO {queue.Table} (id, queue, payload_json, headers_json) VALUES (NEWID(), N'{name}', N'from outside', N'{{}}');",
            queue.As(responder));
    }

    private sealed record Claim(
        string Payload,
        Func<ValueTask> AckAsync,
        Func<TimeSpan, ValueTask> NakAsync,
        Func<CancellationToken, ValueTask<bool>> RenewAsync,
        Func<Exception, bool, CancellationToken, ValueTask<bool>> DeadLetterAsync);

    /// <summary>Everything the application does with its queue, as the login that is not the owner of the table.</summary>
    private static async Task RunThroughAsync(Func<string, string, Task> publishAsync, Func<string, Task<Claim?>> claimAsync, TestQueue queue)
    {
        var answer = await claimAsync("response");
        Assert.Equal("from outside", answer?.Payload);
        await answer!.AckAsync();

        var foreign = await claimAsync("worker"); // the one from before the policy
        Assert.Equal("from outside", foreign?.Payload);
        Assert.True(await foreign!.DeadLetterAsync(new InvalidOperationException("no job"), true, CancellationToken.None));
        Assert.Equal(1, await queue.CountAsync("deadletter"));

        await publishAsync("worker", "job");
        var job = await claimAsync("worker");
        Assert.Equal("job", job?.Payload);
        Assert.True(await job!.RenewAsync(CancellationToken.None));
        await job.NakAsync(TimeSpan.Zero);
        job = await claimAsync("worker");
        Assert.Equal("job", job?.Payload);
        await job!.AckAsync();
        Assert.Equal(0, await queue.CountAsync("worker"));
    }

    // ---------------------------------------------------------------- helpers

    private static async Task EventuallyAsync(Func<Task<bool>> condition)
    {
        using var hangGuard = new CancellationTokenSource(HangGuard);
        while (!await condition())
            await Task.Delay(50, hangGuard.Token);
    }

    /// <summary>The one SQL block on a page of the documentation that contains <paramref name="marker"/>.</summary>
    private static string DocumentedScript(string page, string marker)
    {
        var directory = new DirectoryInfo(AppContext.BaseDirectory);
        while (directory is not null && !File.Exists(Path.Combine(directory.FullName, "AsyncResponse.slnx")))
            directory = directory.Parent;
        Assert.NotNull(directory);

        return Assert.Single(
            Regex.Matches(File.ReadAllText(Path.Combine(directory.FullName, "docs", page)), "```sql(.*?)```", RegexOptions.Singleline).Select(static match => match.Groups[1].Value),
            script => script.Contains(marker, StringComparison.Ordinal));
    }

    private static async Task ExecuteAsync(NpgsqlDataSource dataSource, string sql)
    {
        await using var command = dataSource.CreateCommand(sql);
        await command.ExecuteNonQueryAsync();
    }

    private Task ExecuteSqlServerAsync(string sql) => ExecuteSqlServerAsync(sql, fixture.SqlServerConnectionString);

    private static async Task ExecuteSqlServerAsync(string sql, string connectionString)
    {
        await using var connection = new SqlConnection(connectionString);
        await connection.OpenAsync();
        await using var command = new SqlCommand(sql, connection);
        await command.ExecuteNonQueryAsync();
    }

    /// <summary>Tells when the subscriber has met a server that takes no writes.</summary>
    private sealed class RefusalLogger<T> : ILogger<T>
    {
        private readonly TaskCompletionSource _refused = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public Task Refused => _refused.Task;

        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
        {
            if (exception is PostgresException { SqlState: PostgresErrorCodes.ReadOnlySqlTransaction })
                _refused.TrySetResult();
        }
    }

    internal sealed class DelegateIngress(Func<string, Task> handle) : IAsyncResponseIngress
    {
        public Task HandleResponseMessageAsync(string messageJson, string? correlationId) => handle(messageJson);

        public Task HandleWorkerMessageAsync(string messageJson) => handle(messageJson);
    }

    /// <summary>The remote system the flows ask: it holds each question until the test answers.</summary>
    public sealed class Remote
    {
        private readonly ConcurrentDictionary<string, TaskCompletionSource<string>> _questions = new();

        public void Ask(string name, string correlationId) => Question(name).TrySetResult(correlationId);

        /// <summary>The correlation id of the question of one flow, once it has asked.</summary>
        public Task<string> QuestionAsync(string name) => Question(name).Task;

        private TaskCompletionSource<string> Question(string name) => _questions.GetOrAdd(name, static _ => new(TaskCreationOptions.RunContinuationsAsynchronously));
    }

    public sealed record AskingInput(string Name);

    public sealed class Answer : IAsyncResponsePayload
    {
        public RecoveryAction OnRecovery() => RecoveryAction.Resume;
    }

    public sealed class AskingFlow(Remote remote) : IDurableFlow<AskingInput>
    {
        public Task ExecuteAsync(IDurableFlowContext flow, AskingInput input)
            => flow.AwaitStepAsync<Answer>("ask", correlationId =>
            {
                remote.Ask(input.Name, correlationId);
                return Task.CompletedTask;
            });
    }

    /// <summary>A queue of its own on one of the batch's servers.</summary>
    internal sealed class TestQueue : IAsyncDisposable
    {
        public const int MaxDeliveryAttempts = 3;

        private readonly string _provider;
        private readonly DataBatchFixture _fixture;
        private readonly List<string> _logins = [];
        private readonly List<IDisposable> _resources = [];
        private readonly NpgsqlDataSource? _owner;
        private readonly NpgsqlDataSource? _dataSource;
        private readonly MongoClient? _mongo;
        private readonly SqlServerAsyncResponseTransportOptions _sqlServer = new();
        private readonly MongoDbAsyncResponseTransportOptions _mongoDb = new();

        public TestQueue(string provider, DataBatchFixture fixture, bool behindProxy = false, bool earlyAck = false)
        {
            _provider = provider;
            _fixture = fixture;
            Name = $"ar_r70_{Guid.NewGuid():N}"[..28];
            switch (provider)
            {
                case PostgreSql:
                {
                    var address = new NpgsqlConnectionStringBuilder(fixture.PostgreSqlConnectionString);
                    _owner = NpgsqlDataSource.Create(address.ConnectionString);
                    if (behindProxy)
                    {
                        Proxy = new CuttableProxy(address.Host!, address.Port);
                        (address.Host, address.Port, address.SslMode) = (Proxy.Host, Proxy.Port, SslMode.Disable);
                    }

                    _dataSource = NpgsqlDataSource.Create(address.ConnectionString);
                    PostgreSqlOptions.SchemaName = Name;
                    PostgreSqlOptions.NotificationChannel = Name;
                    PostgreSqlOptions.NotifyOnPublish = false; // so every job here is found by polling
                    PostgreSqlOptions.WorkerSubscriber.MaxDeliveryAttempts = MaxDeliveryAttempts;
                    PostgreSqlOptions.WorkerSubscriber.RedeliveryDelay = TimeSpan.FromMilliseconds(50);
                    if (earlyAck)
                        PostgreSqlOptions.WorkerSubscriber.UseAckAfterEnqueue(1, 8);
                    break;
                }

                case SqlServer:
                {
                    var address = new SqlConnectionStringBuilder(fixture.SqlServerConnectionString);
                    if (behindProxy)
                    {
                        var server = address.DataSource.Replace("tcp:", "", StringComparison.Ordinal).Split(',');
                        Proxy = new CuttableProxy(server[0], server.Length > 1 ? int.Parse(server[1], CultureInfo.InvariantCulture) : 1433);
                        address.DataSource = $"{Proxy.Host},{Proxy.Port}";
                    }

                    // A name of its own, so a pool of its own.
                    address.ApplicationName = Name;
                    _sqlServer.ConnectionString = address.ConnectionString;
                    _sqlServer.SchemaName = Name;
                    _sqlServer.WorkerSubscriber.MaxDeliveryAttempts = MaxDeliveryAttempts;
                    _sqlServer.WorkerSubscriber.RedeliveryDelay = TimeSpan.FromMilliseconds(50);
                    if (earlyAck)
                        _sqlServer.WorkerSubscriber.UseAckAfterEnqueue(1, 8);
                    break;
                }

                default:
                    _mongo = new MongoClient(fixture.MongoDbConnectionString);
                    _mongoDb.DatabaseName = Name;
                    _mongoDb.WorkerSubscriber.MaxDeliveryAttempts = MaxDeliveryAttempts;
                    _mongoDb.WorkerSubscriber.RedeliveryDelay = TimeSpan.FromMilliseconds(50);
                    break;
            }
        }

        /// <summary>The name of the schema, or of the MongoDB database.</summary>
        public string Name { get; }

        public CuttableProxy? Proxy { get; }

        public PostgreSqlAsyncResponseTransportOptions PostgreSqlOptions { get; } = new();

        public SqlServerAsyncResponseTransportOptions SqlServerOptions => _sqlServer;

        public MongoDbAsyncResponseTransportOptions MongoDbOptions => _mongoDb;

        public string Table => _provider == PostgreSql ? $"\"{Name}\".{PostgreSqlOptions.MessageTable}" : $"[{Name}].{_sqlServer.MessageTable}";

        public IMongoCollection<BsonDocument> Collection => _mongo!.GetDatabase(Name).GetCollection<BsonDocument>(_mongoDb.MessageCollection);

        public void AddTransport(AsyncResponseRegistrationBuilder builder, IServiceCollection services)
        {
            switch (_provider)
            {
                case PostgreSql:
                    services.AddSingleton(_dataSource!);
                    builder.WithPostgreSqlTransport(options => (options.SchemaName, options.NotificationChannel) = (Name, Name));
                    break;
                case SqlServer:
                    builder.WithSqlServerTransport(options => (options.ConnectionString, options.SchemaName) = (_sqlServer.ConnectionString, Name));
                    break;
                default:
                    services.AddSingleton<IMongoClient>(_mongo!);
                    services.AddSingleton(_mongo!.GetDatabase(Name));
                    builder.WithMongoDbTransport(options => options.DatabaseName = Name);
                    break;
            }
        }

        public async Task CreateAsync()
        {
            switch (_provider)
            {
                case PostgreSql: await PostgreSqlStore().EnsureCreatedAsync(); break;
                case SqlServer: await SqlServerStore().EnsureCreatedAsync(); break;
                default: await MongoDbStore().EnsureCreatedAsync(); break;
            }
        }

        public BackgroundService CreateWorker(IAsyncResponseIngress ingress, ILoggerFactory? log = null)
        {
            log ??= NullLoggerFactory.Instance;
            BackgroundService worker = _provider switch
            {
                PostgreSql => new PostgreSqlWorkerSubscriber(Options.Create(PostgreSqlOptions), PostgreSqlStore(), ingress, log.CreateLogger<PostgreSqlWorkerSubscriber>()),
                SqlServer => new SqlServerWorkerSubscriber(Options.Create(_sqlServer), SqlServerStore(), ingress, log.CreateLogger<SqlServerWorkerSubscriber>()),
                _ => new MongoDbWorkerSubscriber(Options.Create(_mongoDb), MongoDbStore(), ingress, log.CreateLogger<MongoDbWorkerSubscriber>())
            };
            _resources.Add(worker);
            return worker;
        }

        /// <summary>One claim of the worker queue, by a store whose first use is over.</summary>
        public async Task<Func<Task>> CreateClaimAsync(TimeSpan lease)
        {
            if (_provider == PostgreSql)
            {
                var store = PostgreSqlStore();
                await store.TryClaimAsync("empty", lease, CancellationToken.None);
                return () => store.TryClaimAsync("worker", lease, CancellationToken.None);
            }

            var sqlServer = SqlServerStore();
            await sqlServer.TryClaimAsync("empty", lease, CancellationToken.None);
            return () => sqlServer.TryClaimAsync("worker", lease, CancellationToken.None);
        }

        /// <summary>A row as somebody else writes it, past the transport.</summary>
        public async Task<Guid> InsertAsync(string payload, int attempts)
        {
            var id = Guid.NewGuid();
            await (_provider switch
            {
                PostgreSql => ExecuteAsync($"INSERT INTO {Table} (id, queue, payload_json, attempts, available_at) VALUES ('{id}', 'worker', '{payload}', {attempts}, clock_timestamp());"),
                SqlServer => ExecuteAsync($"INSERT INTO {Table} (id, queue, payload_json, attempts) VALUES ('{id}', N'worker', N'{payload}', {attempts});"),
                _ => Collection.InsertOneAsync(new BsonDocument
                {
                    ["_id"] = new BsonBinaryData(id, GuidRepresentation.Standard),
                    ["queue"] = "worker",
                    ["payload"] = payload,
                    ["headers"] = new BsonArray(),
                    ["created_at"] = DateTime.UtcNow,
                    ["available_at"] = DateTime.UtcNow.AddSeconds(-1),
                    ["locked_until"] = BsonNull.Value,
                    ["lock_id"] = BsonNull.Value,
                    ["attempts"] = attempts,
                    ["dead_letter_reason"] = BsonNull.Value
                })
            });
            return id;
        }

        /// <summary>The attempts of the only row, and whether its place in the order of the claims is the end of its lease.</summary>
        public async Task<(int Attempts, bool IsOutOfTheWay)> RowAsync()
        {
            if (_mongo is not null)
            {
                var document = await Collection.Find(new BsonDocument("queue", "worker")).SingleAsync();
                return (document["attempts"].ToInt32(), document["locked_until"] == document["available_at"]);
            }

            var apart = _provider == PostgreSql ? "extract(epoch FROM locked_until - available_at) * 1000" : "DATEDIFF(ms, available_at, locked_until)";
            return (await ScalarAsync<int>($"SELECT attempts FROM {Table};"), Math.Abs(await ScalarAsync<int>($"SELECT COALESCE(CAST({apart} AS int), 3600000) FROM {Table};")) < 1000); // no lease yet
        }

        /// <summary>The payload of the next job that is due, but for the rows of <paramref name="exceptFor"/>.</summary>
        public async Task<string?> ClaimAsync(IReadOnlyCollection<Guid>? exceptFor)
        {
            var lease = TimeSpan.FromMinutes(5);
            return _provider switch
            {
                PostgreSql => (await PostgreSqlStore().TryClaimAsync("worker", lease, CancellationToken.None, new(exceptFor: () => exceptFor)))?.Payload,
                SqlServer => (await SqlServerStore().TryClaimAsync("worker", lease, CancellationToken.None, new(exceptFor: () => exceptFor)))?.Payload,
                _ => (await MongoDbStore().TryClaimAsync("worker", lease, CancellationToken.None, () => exceptFor))?.Payload
            };
        }

        public async Task<int> CountAsync(string queue) => _provider switch
        {
            PostgreSql or SqlServer => await ScalarAsync<int>($"SELECT CAST(COUNT(*) AS int) FROM {Table} WHERE queue = '{queue}';"),
            _ => (int)await Collection.CountDocumentsAsync(new BsonDocument("queue", queue))
        };

        /// <summary>How much of the lease of the only row is left, by the server's clock.</summary>
        public async Task<TimeSpan> LeaseLeftAsync() => TimeSpan.FromMilliseconds(await ScalarAsync<int>(
            _provider == PostgreSql
                ? $"SELECT CAST(extract(epoch FROM locked_until - clock_timestamp()) * 1000 AS int) FROM {Table};"
                : $"SELECT DATEDIFF(ms, SYSUTCDATETIME(), locked_until) FROM {Table};"));

        /// <summary>Holds the whole table until it is disposed, as a migration or a lock escalation does.</summary>
        public async Task<IAsyncDisposable> LockTheTableAsync()
        {
            if (_provider == PostgreSql)
            {
                var connection = await _owner!.OpenConnectionAsync();
                await using var command = connection.CreateCommand();
                command.CommandText = $"BEGIN; LOCK TABLE {Table} IN ACCESS EXCLUSIVE MODE;";
                await command.ExecuteNonQueryAsync();
                return connection;
            }

            var session = new SqlConnection(new SqlConnectionStringBuilder(_fixture.SqlServerConnectionString) { Pooling = false }.ConnectionString);
            await session.OpenAsync();
            await using var hold = new SqlCommand($"BEGIN TRANSACTION; SELECT COUNT(*) FROM {Table} WITH (TABLOCKX, HOLDLOCK);", session);
            await hold.ExecuteNonQueryAsync();
            return session;
        }

        public async Task<bool> ClaimWaitsForALockAsync() => await ScalarAsync<int>(
            _provider == PostgreSql
                ? $"SELECT CAST(COUNT(*) AS int) FROM pg_stat_activity WHERE wait_event_type = 'Lock' AND query LIKE '%{Name}%' AND pid <> pg_backend_pid();"
                : $"SELECT COUNT(*) FROM sys.dm_exec_requests r JOIN sys.dm_exec_sessions s ON s.session_id = r.session_id WHERE r.blocking_session_id <> 0 AND s.program_name = N'{Name}';") > 0;

        public string LoginName(string suffix)
        {
            var login = $"{Name}_{suffix}";
            _logins.Add(login);
            return login;
        }

        /// <summary>A login with the rights the documentation gives the application: data rights, and not the table's owner.</summary>
        public async Task<string> CreateApplicationLoginAsync()
        {
            var login = LoginName("app");
            await ExecuteAsync(_provider == PostgreSql
                ? $"""
                  CREATE ROLE "{login}" LOGIN PASSWORD '{Password}';
                  GRANT USAGE ON SCHEMA "{Name}" TO "{login}";
                  GRANT SELECT, INSERT, UPDATE, DELETE ON {Table} TO "{login}";
                  """
                : $"""
                  CREATE LOGIN [{login}] WITH PASSWORD = '{Password}';
                  CREATE USER [{login}] FOR LOGIN [{login}];
                  GRANT SELECT, INSERT, UPDATE, DELETE ON {Table} TO [{login}];
                  """);
            return login;
        }

        /// <summary>The connection string of a login that <see cref="LoginName"/> has named.</summary>
        public string As(string login) => _provider == PostgreSql
            ? new NpgsqlConnectionStringBuilder(_fixture.PostgreSqlConnectionString) { Username = login, Password = Password }.ConnectionString
            : new SqlConnectionStringBuilder(_fixture.SqlServerConnectionString) { UserID = login, Password = Password, Pooling = false }.ConnectionString;

        public async Task ExecuteAsync(string sql)
        {
            if (_provider == PostgreSql)
                await Round70DbTransportIntegrationTests.ExecuteAsync(_owner!, sql);
            else
                await ExecuteSqlServerAsync(sql, _fixture.SqlServerConnectionString);
        }

        public async Task<T> ScalarAsync<T>(string sql)
        {
            if (_provider == PostgreSql)
            {
                await using var question = _owner!.CreateCommand(sql);
                return (T)(await question.ExecuteScalarAsync())!;
            }

            await using var connection = new SqlConnection(_fixture.SqlServerConnectionString);
            await connection.OpenAsync();
            await using var command = new SqlCommand(sql, connection);
            return (T)(await command.ExecuteScalarAsync())!;
        }

        public PostgreSqlTransportStore PostgreSqlStore() => Kept(new PostgreSqlTransportStore(_dataSource!, Options.Create(PostgreSqlOptions)));

        public SqlServerTransportStore SqlServerStore() => Kept(new SqlServerTransportStore(Options.Create(_sqlServer)));

        public MongoDbTransportStore MongoDbStore() => Kept(new MongoDbTransportStore(_mongo!.GetDatabase(Name), Options.Create(_mongoDb)));

        private T Kept<T>(T resource)
            where T : IDisposable
        {
            _resources.Add(resource);
            return resource;
        }

        public async ValueTask DisposeAsync()
        {
            foreach (var resource in _resources)
                resource.Dispose();
            if (Proxy is not null)
                await Proxy.DisposeAsync();
            switch (_provider)
            {
                case PostgreSql:
                    await _dataSource!.DisposeAsync();
                    await ExecuteAsync($"DROP SCHEMA IF EXISTS \"{Name}\" CASCADE;");
                    foreach (var login in _logins)
                    {
                        // One that a failed test has not got round to creating would hide that failure.
                        if (await ScalarAsync<bool>($"SELECT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = '{login}');"))
                            await ExecuteAsync($"""DROP OWNED BY "{login}"; DROP ROLE "{login}";""");
                    }

                    await _owner!.DisposeAsync();
                    break;

                case SqlServer:
                    await ExecuteAsync($"DROP SECURITY POLICY IF EXISTS [{Name}].asyncresponse_responders; DROP FUNCTION IF EXISTS [{Name}].asyncresponse_may_insert; DROP TABLE IF EXISTS {Table}; DROP SCHEMA IF EXISTS [{Name}];");
                    foreach (var login in _logins)
                        await ExecuteAsync($"DROP USER IF EXISTS [{login}]; IF SUSER_ID(N'{login}') IS NOT NULL DROP LOGIN [{login}];");
                    break;

                default:
                    await _mongo!.DropDatabaseAsync(Name);
                    _mongo.Dispose();
                    break;
            }
        }
    }

    /// <summary>A <see cref="FaultProxy"/> that says whether it has been cut.</summary>
    internal sealed class CuttableProxy(string host, int port) : IAsyncDisposable
    {
        private readonly FaultProxy _proxy = new(host, port);
        private volatile bool _cut;

        public string Host => _proxy.Host;

        public int Port => _proxy.Port;

        public bool IsCut => _cut;

        public void Cut()
        {
            _proxy.Cut();
            _cut = true;
        }

        public void Freeze() => _proxy.Freeze();

        public void Restore() => _proxy.Restore();

        public ValueTask DisposeAsync() => _proxy.DisposeAsync();
    }
}
