using System.Diagnostics;
using System.Globalization;
using System.Reflection;
using System.Text;
using System.Text.Json;
using Amazon.Runtime;
using Amazon.SQS;
using AsyncResponse.IntegrationTests.CrashWorker;
using AsyncResponse.Transports.NATS;
using Microsoft.Extensions.DependencyInjection;
using NATS.Client.Core;
using NATS.Client.JetStream;
using Npgsql;
using Xunit;

namespace AsyncResponse.IntegrationTests;

/// <summary>
/// Abrupt-process-crash recovery for durable flows, on a durable broker/store pair (the PostgreSQL
/// worker transport and the PostgreSQL flow-state store — one container). A run that is killed while it
/// only waits is tried on NATS and SQS as well, which count the deliveries of its message themselves.
/// <para>
/// Everything else that calls itself a recovery test is gentler than a crash: the test harness's
/// <c>SimulateRestartAsync</c> stops services gracefully and expires leases by hand, the sample's
/// <c>/crash</c> endpoint only drops subscriptions in a process that keeps living, and the transport
/// outage contract merely starts a consumer late. Here a real worker process
/// (<c>tests/AsyncResponse.IntegrationTests.CrashWorker</c>) is SIGKILLed mid-delivery — no
/// <c>finally</c>, no host stop, no lease release, no queue settlement — and a second process is
/// started against the unchanged database.
/// </para>
/// <para>
/// The suite only ever READS the database between the two processes. It never deletes a lease,
/// touches a ledger, republishes a wake-up, or calls <c>ResumeAsync</c>: a run that needs any of
/// that to finish is exactly the failure these tests exist to catch.
/// </para>
/// </summary>
[Collection(DataCollection.Name)]
[Trait(Batches.Trait, Batches.Data)]
public sealed class DurableFlowAbruptCrashRecoveryTests(DataBatchFixture fixture, ITestOutputHelper output)
{
    // The queue's claim visibility is deliberately much shorter than every owner lease below: the
    // dead owner's job is redelivered ~2 s after the crash, so the successor meets the owner's
    // execution lease while it is still UNEXPIRED. That collision is the scenario; a redelivery
    // arriving after the lease lapsed would pass on any engine and prove nothing, so every test
    // asserts from the lease journal that the collision really happened.
    private static readonly TimeSpan LockTimeout = TimeSpan.FromSeconds(2);

    // 20 s, not the 10 s this started with: the scenario's premise is that the redelivery reaches
    // the successor BEFORE this lease expires, and on a CI runner sharing four cores with the data
    // fleet a cold `dotnet` start plus the 2 s claim lapse can eat most of ten seconds. Each
    // scenario waits the lease out, so this is also most of the suite's running time.
    private static readonly LeaseSettings DefaultLease = new(TimeSpan.FromSeconds(20), TimeSpan.FromSeconds(5));

    // The configuration-change pair: the owner's deployment issued a 20 s lease; the successor's
    // deployment is configured with 1 s / 300 ms. A successor that judges a held lease by its OWN
    // window gives up after 1.3 s — 16+ s before the dead owner's lease can expire.
    private static readonly LeaseSettings LongOwnerLease = new(TimeSpan.FromSeconds(20), TimeSpan.FromSeconds(5));
    private static readonly LeaseSettings ShortSuccessorLease = new(TimeSpan.FromSeconds(1), TimeSpan.FromMilliseconds(300));

    // For the run that is killed again and again while it only waits. Here the other order is the scenario: the lease has
    // lapsed by the time its message is redelivered, even if two thirds of the hold on it are left when the process dies.
    // So each process takes the wait up at once, on a delivery that the broker has counted. Every kill costs that time.
    private static readonly LeaseSettings WaitingLease = new(TimeSpan.FromSeconds(3), TimeSpan.FromMilliseconds(750));
    private static readonly TimeSpan WaitingLockTimeout = TimeSpan.FromSeconds(5);

    // The DEFAULT retry budget of all three transports, on purpose. The built-in stores
    // report their leases, so a contended wake-up is waited out in place on ONE
    // delivery; a budget inflated to survive being handed back to the queue every
    // second would hide a regression to that fallback, which under these defaults
    // dead-letters the wake-up before a 20 s owner lease has expired.
    private const int MaxDeliveryAttempts = 5;

    private static readonly TimeSpan SubprocessStartBudget = TimeSpan.FromSeconds(60);
    private static readonly TimeSpan CrashBudget = TimeSpan.FromSeconds(60);

    // On top of the owner's lease: what the successor may spend on startup, the takeover, and the
    // rest of the flow (a publish, a child flow, three checkpoints) on a loaded CI runner.
    private static readonly TimeSpan CompletionSlack = TimeSpan.FromSeconds(60);

    [Fact]
    public async Task KilledAfterLeaseAcquisition_SuccessorCompletesTheRun()
    {
        await using var scenario = CrashScenario.Create(fixture, output, "lease-acquired");
        await scenario.RunAsync(async () =>
        {
            await scenario.StartFlowAsync();
            var crashed = await scenario.RunOwnerUntilItCrashesAsync(CrashWorkerContract.CrashPoints.AfterLeaseAcquired, DefaultLease);

            // Died before the executor's first write: nothing but the lease records the attempt.
            Assert.Equal(0, crashed.State.Attempts);
            Assert.True(crashed.State.Steps is null or { Count: 0 }, "No step may be recorded before the first checkpoint.");

            await scenario.RunSuccessorToCompletionAsync(DefaultLease, crashed);

            var effects = await scenario.ReadEffectsAsync();
            effects.AssertExecutions(CrashWorkerContract.Steps.First, owner: 0, successor: 1);
            effects.AssertExecutions(CrashWorkerContract.Steps.Second, owner: 0, successor: 1);
            effects.AssertExecutions(CrashWorkerContract.Steps.Publish, owner: 0, successor: 1);
            effects.AssertExecutions(CrashWorkerContract.Steps.PublishedJob, owner: 0, successor: 1);
            effects.AssertExecutions(CrashWorkerContract.Steps.ChildWork, owner: 0, successor: 1);
            effects.AssertExecutions(CrashWorkerContract.Steps.Last, owner: 0, successor: 1);
        });
    }

    /// <summary>
    /// The configuration-change takeover. The dead owner's lease was issued under a LONGER
    /// <c>ExecutionLeaseDuration</c> than the successor is configured with, and the queue redelivers
    /// the run's only wake-up while that lease is still unexpired. An engine that waits out its own
    /// lease window and then acknowledges the wake-up "as a duplicate" strands the run as
    /// <c>Running</c> forever: nothing is queued, nothing holds the lease, nothing will ever wake it.
    /// </summary>
    [Fact]
    public async Task KilledAfterLeaseAcquisition_SuccessorWithAMuchShorterLease_StillCompletesTheRun()
    {
        await using var scenario = CrashScenario.Create(fixture, output, "shorter-lease");
        await scenario.RunAsync(async () =>
        {
            await scenario.StartFlowAsync();
            var crashed = await scenario.RunOwnerUntilItCrashesAsync(CrashWorkerContract.CrashPoints.AfterLeaseAcquired, LongOwnerLease);
            Assert.Equal(0, crashed.State.Attempts);

            await scenario.RunSuccessorToCompletionAsync(ShortSuccessorLease, crashed);

            var effects = await scenario.ReadEffectsAsync();
            effects.AssertExecutions(CrashWorkerContract.Steps.First, owner: 0, successor: 1);
            effects.AssertExecutions(CrashWorkerContract.Steps.Last, owner: 0, successor: 1);
        });
    }

    [Fact]
    public async Task KilledAfterAStepCheckpoint_SuccessorResumesFromIt_WithoutReexecutingTheStep()
    {
        await using var scenario = CrashScenario.Create(fixture, output, "step-checkpoint");
        await scenario.RunAsync(async () =>
        {
            await scenario.StartFlowAsync();
            var crashed = await scenario.RunOwnerUntilItCrashesAsync(CrashWorkerContract.CrashPoints.AfterStepCheckpoint, DefaultLease);

            Assert.Equal(1, crashed.State.Attempts);
            Assert.True(crashed.StepCompleted(CrashWorkerContract.Steps.First), "step-1's checkpoint must be persisted at this crash point.");
            Assert.Null(crashed.Step(CrashWorkerContract.Steps.Second));

            await scenario.RunSuccessorToCompletionAsync(DefaultLease, crashed);

            // The checkpoint is the whole point: the step the owner completed is never run again.
            var effects = await scenario.ReadEffectsAsync();
            effects.AssertExecutions(CrashWorkerContract.Steps.First, owner: 1, successor: 0);
            effects.AssertExecutions(CrashWorkerContract.Steps.Second, owner: 0, successor: 1);
            effects.AssertExecutions(CrashWorkerContract.Steps.Publish, owner: 0, successor: 1);
            effects.AssertExecutions(CrashWorkerContract.Steps.PublishedJob, owner: 0, successor: 1);
            effects.AssertExecutions(CrashWorkerContract.Steps.ChildWork, owner: 0, successor: 1);
            effects.AssertExecutions(CrashWorkerContract.Steps.Last, owner: 0, successor: 1);
        });
    }

    [Fact]
    public async Task KilledAfterAPublish_BeforeItsCheckpoint_SuccessorRepublishes_AndCompletesTheRun()
    {
        await using var scenario = CrashScenario.Create(fixture, output, "publish-no-checkpoint");
        await scenario.RunAsync(async () =>
        {
            await scenario.StartFlowAsync();
            var crashed = await scenario.RunOwnerUntilItCrashesAsync(CrashWorkerContract.CrashPoints.AfterPublishBeforeCheckpoint, DefaultLease);

            Assert.True(crashed.StepCompleted(CrashWorkerContract.Steps.Second));
            Assert.False(crashed.StepCompleted(CrashWorkerContract.Steps.Publish), "The publish step's checkpoint must NOT be persisted at this crash point.");
            // The owner's unsettled flow job plus the job its publish step committed before dying.
            Assert.Equal(2, crashed.QueuedJobs);

            await scenario.RunSuccessorToCompletionAsync(DefaultLease, crashed);

            var effects = await scenario.ReadEffectsAsync();
            effects.AssertExecutions(CrashWorkerContract.Steps.First, owner: 1, successor: 0);
            effects.AssertExecutions(CrashWorkerContract.Steps.Second, owner: 1, successor: 0);

            // No checkpoint, so the step runs again — and publishes again. At-least-once made
            // visible: neither publication is lost, and the duplicate is the handler's to absorb.
            effects.AssertExecutions(CrashWorkerContract.Steps.Publish, owner: 1, successor: 1);
            effects.AssertExecutions(CrashWorkerContract.Steps.PublishedJob, owner: 0, successor: 2);
            effects.AssertExecutions(CrashWorkerContract.Steps.ChildWork, owner: 0, successor: 1);
            effects.AssertExecutions(CrashWorkerContract.Steps.Last, owner: 0, successor: 1);
        });
    }

    [Fact]
    public async Task KilledAfterAChildCheckpoint_BeforeTheChildIsPublished_SuccessorPublishesIt_AndCompletesBothRuns()
    {
        await using var scenario = CrashScenario.Create(fixture, output, "child-no-publish");
        await scenario.RunAsync(async () =>
        {
            await scenario.StartFlowAsync();
            var crashed = await scenario.RunOwnerUntilItCrashesAsync(CrashWorkerContract.CrashPoints.AfterChildCheckpointBeforePublish, DefaultLease);

            // The reverse boundary: both writes landed, the publish did not. The child exists, is
            // Running, was never executed, holds no lease — and no queued job will ever run it.
            Assert.Equal(scenario.ChildFlowId, crashed.Step(CrashWorkerContract.Steps.Child)?.ChildFlowId);
            Assert.False(crashed.StepCompleted(CrashWorkerContract.Steps.Child));
            var orphan = await scenario.ReadLedgerAsync(scenario.ChildFlowId);
            Assert.NotNull(orphan);
            Assert.Equal(FlowRunStatus.Running, orphan.State.Status);
            Assert.Equal(0, orphan.State.Attempts);
            Assert.Null(orphan.LeaseId);
            Assert.Equal(0, await scenario.CountQueuedJobsMentioningAsync(scenario.ChildFlowId));

            await scenario.RunSuccessorToCompletionAsync(DefaultLease, crashed);

            var effects = await scenario.ReadEffectsAsync();
            effects.AssertExecutions(CrashWorkerContract.Steps.First, owner: 1, successor: 0);
            effects.AssertExecutions(CrashWorkerContract.Steps.Second, owner: 1, successor: 0);
            effects.AssertExecutions(CrashWorkerContract.Steps.Publish, owner: 1, successor: 0);
            effects.AssertExecutions(CrashWorkerContract.Steps.PublishedJob, owner: 0, successor: 1);
            effects.AssertExecutions(CrashWorkerContract.Steps.ChildWork, owner: 0, successor: 1);
            effects.AssertExecutions(CrashWorkerContract.Steps.Last, owner: 0, successor: 1);
        });
    }

    /// <summary>
    /// Processes die one after the other while the run only waits, as often as its message may be delivered at all. None of
    /// them counts: the PostgreSQL transport takes its own count back for as long as a flow waits, and where the broker
    /// counts the engine trades the message in for a fresh one. The request goes out once, and the timer keeps its time.
    /// </summary>
    [Theory]
    [InlineData(CrashWorkerContract.Transports.PostgreSql, CrashWorkerContract.CrashPoints.WhileAwaiting)]
    [InlineData(CrashWorkerContract.Transports.PostgreSql, CrashWorkerContract.CrashPoints.WhileSleeping)]
    [InlineData(CrashWorkerContract.Transports.Nats, CrashWorkerContract.CrashPoints.WhileAwaiting)]
    [InlineData(CrashWorkerContract.Transports.Nats, CrashWorkerContract.CrashPoints.WhileSleeping)]
    [InlineData(CrashWorkerContract.Transports.Sqs, CrashWorkerContract.CrashPoints.WhileAwaiting)]
    [InlineData(CrashWorkerContract.Transports.Sqs, CrashWorkerContract.CrashPoints.WhileSleeping)]
    public async Task KilledAgainAndAgainWhileItOnlyWaits_TheRunEndsOnce_AndItsWakeUpIsNeverDeadLettered(string transport, string crashPoint)
    {
        var asks = crashPoint == CrashWorkerContract.CrashPoints.WhileAwaiting;
        await using var scenario = CrashScenario.Create(
            fixture, output, crashPoint, transport, asks ? CrashWorkerContract.Waits.Answer : CrashWorkerContract.Waits.Timer);
        await scenario.RunAsync(async () =>
        {
            await scenario.StartFlowAsync();
            var first = await scenario.KillWhileItWaitsAsync(crashPoint, number: 1);
            Assert.Equal(asks, first.PendingCorrelationId is not null);
            Assert.Equal(asks, first.WakeAtUtc is null);
            for (var number = 2; number <= MaxDeliveryAttempts; number++)
            {
                // Each process has taken up the wait of the one before it.
                var again = await scenario.KillWhileItWaitsAsync(crashPoint, number);
                Assert.Equal((first.PendingCorrelationId, first.WakeAtUtc), (again.PendingCorrelationId, again.WakeAtUtc));
            }

            await scenario.EndTheWaitAsync(first.PendingCorrelationId);

            var effects = await scenario.ReadEffectsAsync();
            Assert.Equal(asks ? 1 : 0, effects.CountOf(CrashWorkerContract.Steps.Ask));
            Assert.Equal(1, effects.CountOf(CrashWorkerContract.Steps.Last));
        });
    }

    private sealed record LeaseSettings(TimeSpan Duration, TimeSpan RenewInterval);

    /// <summary>One ledger row and the queue around it, read in a single statement (one snapshot) where that is in PostgreSQL too.</summary>
    private sealed record LedgerSnapshot(
        FlowState State,
        string? LeaseId,
        DateTime? LeaseExpiresAtUtc,
        bool LeaseUnexpired,
        long QueuedJobs,
        long DeadLetters)
    {
        public FlowStepState? Step(string name)
            => State.Steps is { } steps && steps.TryGetValue(name, out var step) ? step : null;

        public bool StepCompleted(string name) => Step(name) is { Completed: true };
    }

    private sealed record LeaseAttempt(string Worker, bool Acquired, DateTime AtUtc);

    private sealed class Effects(Dictionary<(string Step, string Worker), int> executions)
    {
        public void AssertExecutions(string step, int owner, int successor)
        {
            Assert.True(
                owner == Count(step, CrashScenario.OwnerLabel) && successor == Count(step, CrashScenario.SuccessorLabel),
                $"Step '{step}': expected {owner} execution(s) by the owner and {successor} by the successor, " +
                $"found {Count(step, CrashScenario.OwnerLabel)} and {Count(step, CrashScenario.SuccessorLabel)}.");
        }

        /// <summary>How often a step ran, whichever worker ran it.</summary>
        public int CountOf(string step) => executions.Where(entry => entry.Key.Step == step).Sum(entry => entry.Value);

        private int Count(string step, string worker) => executions.GetValueOrDefault((step, worker));
    }

    /// <summary>The queue of a scenario whose jobs are not in PostgreSQL.</summary>
    /// <param name="Url">Where its workers find it.</param>
    /// <param name="CountAsync">The jobs that are not settled, and those among the dead letters.</param>
    /// <param name="DeleteAsync">Removes it.</param>
    private sealed record Broker(string Url, Func<Task<(long Queued, long Dead)>> CountAsync, Func<Task> DeleteAsync)
    {
        public static Broker? Of(string transport, DataBatchFixture fixture, string schema) => transport switch
        {
            CrashWorkerContract.Transports.PostgreSql => null,
            CrashWorkerContract.Transports.Nats => Nats(fixture.NatsConnectionString, schema),
            CrashWorkerContract.Transports.Sqs => Sqs(fixture.LocalStackServiceUrl, schema),
            _ => throw new ArgumentOutOfRangeException(nameof(transport), transport, null)
        };

        private static Broker Nats(string url, string schema)
        {
            var names = new NatsTransportSubjectSchema(new NatsAsyncResponseTransportOptions { SubjectPrefix = schema });
            return new Broker(
                url,
                () => WithAsync(async jetStream => (await CountInAsync(jetStream, names.WorkerStream), await CountInAsync(jetStream, names.DeadLetterStream))),
                () => WithAsync(async jetStream =>
                {
                    var deleted = 0;
                    foreach (var stream in new[] { names.WorkerStream, names.ResponseStream, names.DeadLetterStream })
                        deleted += await jetStream.DeleteStreamAsync(stream) ? 1 : 0;
                    return deleted;
                }));

            async Task<T> WithAsync<T>(Func<NatsJSContext, Task<T>> act)
            {
                await using var connection = new NatsConnection(new NatsOpts { Url = url });
                return await act(new NatsJSContext(connection));
            }

            static async Task<long> CountInAsync(NatsJSContext jetStream, string stream)
                => (long)(await jetStream.GetStreamAsync(stream)).Info.State.Messages;
        }

        private static Broker Sqs(string url, string schema)
        {
            var queue = CrashWorkerContract.SqsQueue(schema, "worker");
            var responses = CrashWorkerContract.SqsQueue(schema, "response");
            const string dead = "-dlq"; // the transport's default
            return new Broker(
                url,
                () => WithAsync(async client => (await CountInAsync(client, queue), await CountInAsync(client, queue + dead))),
                () => WithAsync(async client =>
                {
                    var deleted = 0;
                    foreach (var name in new[] { queue, queue + dead, responses, responses + dead })
                    {
                        await client.DeleteQueueAsync((await client.GetQueueUrlAsync(name)).QueueUrl);
                        deleted++;
                    }

                    return deleted;
                }));

            async Task<T> WithAsync<T>(Func<AmazonSQSClient, Task<T>> act)
            {
                using var client = new AmazonSQSClient(
                    new BasicAWSCredentials("test", "test"), new AmazonSQSConfig { ServiceURL = url, AuthenticationRegion = "us-east-1" });
                return await act(client);
            }

            static async Task<long> CountInAsync(AmazonSQSClient client, string name)
            {
                var attributes = await client.GetQueueAttributesAsync(
                    (await client.GetQueueUrlAsync(name)).QueueUrl,
                    ["ApproximateNumberOfMessages", "ApproximateNumberOfMessagesNotVisible", "ApproximateNumberOfMessagesDelayed"]);
                return (long)attributes.ApproximateNumberOfMessages + attributes.ApproximateNumberOfMessagesNotVisible + attributes.ApproximateNumberOfMessagesDelayed;
            }
        }
    }

    /// <summary>
    /// One scenario: a private PostgreSQL schema (and a queue elsewhere, if its transport is another), the
    /// subprocesses run against it, and read-only probes. Disposal kills whatever is still running and drops
    /// the schema.
    /// </summary>
    private sealed class CrashScenario : IAsyncDisposable
    {
        public const string OwnerLabel = "owner";
        public const string SuccessorLabel = "successor";
        private const string DeadLetterQueue = "deadletter"; // the transport's default

        private readonly string _connectionString;
        private readonly NpgsqlDataSource _dataSource;
        private readonly ITestOutputHelper _output;
        private readonly string _name;
        private readonly string _schema;
        private readonly string _transport;
        private readonly Broker? _broker;
        private readonly string? _waitsFor;
        private readonly List<CrashWorkerProcess> _processes = [];

        private CrashScenario(DataBatchFixture fixture, ITestOutputHelper output, string name, string transport, string? waitsFor)
        {
            _connectionString = fixture.PostgreSqlConnectionString;
            _dataSource = NpgsqlDataSource.Create(_connectionString);
            _output = output;
            _name = name;
            _transport = transport;
            _waitsFor = waitsFor;

            var run = Guid.NewGuid().ToString("N")[..12];
            _schema = $"crashsuite_{run}";
            _broker = Broker.Of(transport, fixture, _schema);
            FlowId = $"crash-{name}-{run}";
        }

        public string FlowId { get; }
        public string ChildFlowId => CrashWorkerContract.ChildFlowId(FlowId);

        /// <param name="fixture">Where the servers are.</param>
        /// <param name="output">The test's.</param>
        /// <param name="name">Names the run.</param>
        /// <param name="transport">One of <see cref="CrashWorkerContract.Transports"/>.</param>
        /// <param name="waitsFor">One of <see cref="CrashWorkerContract.Waits"/>, or <c>null</c> for the flow that never waits.</param>
        public static CrashScenario Create(
            DataBatchFixture fixture, ITestOutputHelper output, string name, string transport = CrashWorkerContract.Transports.PostgreSql, string? waitsFor = null)
        {
            var scenario = new CrashScenario(fixture, output, name, transport, waitsFor);

            // Fail here, by name, rather than as an opaque "process exited with 150".
            var assembly = CrashWorkerProcess.WorkerAssemblyPath;
            Assert.True(
                File.Exists(assembly) && File.Exists(Path.ChangeExtension(assembly, ".runtimeconfig.json")),
                $"The crash worker is not runnable: '{assembly}' or its runtimeconfig.json is missing. " +
                "That path is the worker project's own build output, stamped into this assembly at build time; rebuild the integration tests.");

            return scenario;
        }

        /// <summary>
        /// Runs the scenario body and attaches every subprocess's stdout/stderr to the test output,
        /// pass or fail: a failure is unreadable without the workers' own account of it, and a pass
        /// keeps the timeline (when the redelivery arrived, how long the takeover waited) in the TRX.
        /// </summary>
        public async Task RunAsync(Func<Task> body)
        {
            try
            {
                await body();
            }
            finally
            {
                // Kill first so the transcripts are complete and no worker is still writing them.
                foreach (var process in _processes)
                    await process.StopAsync();
                foreach (var process in _processes)
                    _output.WriteLine(process.Transcript());
            }
        }

        public async Task StartFlowAsync()
        {
            var starter = Spawn("starter", CrashWorkerContract.Roles.Start, CrashWorkerContract.CrashPoints.None, DefaultLease);
            var exitCode = await starter.WaitForExitAsync(SubprocessStartBudget);
            Assert.True(exitCode == 0, $"The starter exited with {exitCode}.");
            Assert.Contains($"{CrashWorkerContract.StartedMarker} {FlowId}", starter.Output(), StringComparison.Ordinal);
        }

        /// <summary>
        /// Starts the owner with <paramref name="crashPoint"/> armed, waits for it to kill itself, and
        /// returns the ledger it left behind after asserting what every crash point has in common:
        /// an abnormal death at the armed point, a <c>Running</c> ledger, a persisted lease that the
        /// database still considers unexpired, and an unsettled queue claim.
        /// </summary>
        public async Task<LedgerSnapshot> RunOwnerUntilItCrashesAsync(string crashPoint, LeaseSettings lease)
        {
            var owner = Spawn(OwnerLabel, CrashWorkerContract.Roles.Worker, crashPoint, lease);
            var exitCode = await owner.WaitForExitAsync(CrashBudget);

            Assert.True(exitCode != 0, "The owner exited cleanly; it was supposed to be killed at its crash point.");
            Assert.Contains($"{CrashWorkerContract.CrashMarker} {crashPoint} flow={FlowId}", owner.Output(), StringComparison.Ordinal);

            var crashed = await ReadLedgerAsync(FlowId);
            Assert.NotNull(crashed);
            Assert.Equal(FlowRunStatus.Running, crashed.State.Status);
            Assert.NotNull(crashed.LeaseId);
            Assert.True(
                crashed.LeaseUnexpired,
                $"The dead owner's lease (expires {crashed.LeaseExpiresAtUtc:O}) must still be unexpired right after the crash; " +
                "otherwise the successor takes over an expired lease and the scenario proves nothing.");
            Assert.True(crashed.QueuedJobs >= 1, "The dead owner's job must still be in the queue: it died without settling its claim.");
            Assert.Equal(0, crashed.DeadLetters);
            return crashed;
        }

        /// <summary>
        /// Starts the successor against the unchanged database and waits — reading only — until the
        /// run and its child are <c>Succeeded</c> and the queue has drained.
        /// </summary>
        public async Task RunSuccessorToCompletionAsync(LeaseSettings lease, LedgerSnapshot crashed)
        {
            var successor = Spawn(SuccessorLabel, CrashWorkerContract.Roles.Worker, CrashWorkerContract.CrashPoints.None, lease);

            var ownerLeaseRemaining = crashed.LeaseExpiresAtUtc!.Value - DateTime.UtcNow;
            var budget = (ownerLeaseRemaining > TimeSpan.Zero ? ownerLeaseRemaining : TimeSpan.Zero) + CompletionSlack;
            var deadline = Stopwatch.StartNew();
            LedgerSnapshot? last = null;
            long drained = -1;

            while (deadline.Elapsed < budget)
            {
                Assert.False(successor.HasExited, $"The successor died with exit code {successor.ExitCodeOrNull}.");

                last = await ReadLedgerAsync(FlowId);
                Assert.NotNull(last);
                Assert.True(last.DeadLetters == 0, "The run's wake-up was dead-lettered: only an operator could revive it now.");

                // Every wake-up is published before the job that produced it is acknowledged, so a
                // Running ledger always has a job behind it. Running with an empty queue — read in
                // one snapshot — is a stranded run: no amount of waiting will finish it. Say so now
                // instead of timing out.
                Assert.False(
                    last.State.Status == FlowRunStatus.Running && last.QueuedJobs == 0,
                    $"Flow '{FlowId}' is stranded: its ledger is still Running (attempts {last.State.Attempts}, lease '{last.LeaseId}' " +
                    $"expiring {last.LeaseExpiresAtUtc:O}) but the worker queue is empty — the successor acknowledged the run's only wake-up " +
                    "without executing it.");

                if (last.State.Status == FlowRunStatus.Succeeded)
                {
                    // The terminal checkpoint precedes the acknowledgement of the job that wrote it.
                    drained = last.QueuedJobs;
                    if (drained == 0)
                        break;
                }
                else
                {
                    Assert.Equal(FlowRunStatus.Running, last.State.Status);
                }

                await Task.Delay(250);
            }

            Assert.True(
                last is { State.Status: FlowRunStatus.Succeeded } && drained == 0,
                $"Flow '{FlowId}' did not complete within {budget}: status {last?.State.Status}, attempts {last?.State.Attempts}, " +
                $"queued jobs {last?.QueuedJobs}, lease '{last?.LeaseId}' expiring {last?.LeaseExpiresAtUtc:O}.");

            Assert.NotNull(last);
            Assert.Null(last.LeaseId); // released by the successor, not left to expire

            // Waited out in place, not bounced off the queue: the store reports the dead owner's
            // lease, so the successor never has to give the wake-up back to the transport.
            Assert.DoesNotContain(nameof(DurableFlowLeaseContendedException), successor.Output(), StringComparison.Ordinal);

            var child = await ReadLedgerAsync(ChildFlowId);
            Assert.NotNull(child);
            Assert.Equal(FlowRunStatus.Succeeded, child.State.Status);

            // The premise, proven rather than assumed: the successor met the dead owner's lease
            // while the database still considered it unexpired, was refused, and did not get in
            // until it had expired — nobody broke the lease for it.
            var attempts = await ReadLeaseJournalAsync(FlowId);
            var ownerLeaseExpiry = crashed.LeaseExpiresAtUtc.Value;
            Assert.Single(attempts, attempt => attempt is { Worker: OwnerLabel, Acquired: true });
            Assert.Contains(attempts, attempt => attempt is { Worker: SuccessorLabel, Acquired: false } && attempt.AtUtc < ownerLeaseExpiry);
            var takeover = attempts.First(attempt => attempt is { Worker: SuccessorLabel, Acquired: true });
            Assert.True(
                takeover.AtUtc >= ownerLeaseExpiry,
                $"The successor acquired the lease at {takeover.AtUtc:O}, before the owner's lease expired at {ownerLeaseExpiry:O}.");
        }

        /// <summary>
        /// Starts one more worker of a run that waits, lets it kill itself in the middle of that, and returns the step it
        /// was waiting in.
        /// </summary>
        public async Task<FlowStepState> KillWhileItWaitsAsync(string crashPoint, int number)
        {
            var worker = Spawn($"worker-{number}", CrashWorkerContract.Roles.Worker, crashPoint, WaitingLease);
            var exitCode = await worker.WaitForExitAsync(CrashBudget);
            Assert.True(exitCode != 0, $"Worker {number} exited cleanly; it was supposed to be killed while the run waits.");
            Assert.Contains($"{CrashWorkerContract.CrashMarker} {crashPoint} flow={FlowId}", worker.Output(), StringComparison.Ordinal);

            var killed = await ReadLedgerAsync(FlowId);
            Assert.NotNull(killed);
            Assert.Equal(FlowRunStatus.Running, killed.State.Status);
            Assert.True(killed.DeadLetters == 0, $"The wake-up of the waiting run was dead-lettered with {number} dead process(es).");
            var step = Assert.Single(killed.State.Steps!).Value;
            Assert.False(step.Completed);
            return step;
        }

        /// <summary>
        /// Starts a worker that nobody kills, gives the run what it waits for, and looks on until it has ended and its queue
        /// is empty: the answer to <paramref name="correlationId"/>, or a clock on which the timer is up.
        /// </summary>
        public async Task EndTheWaitAsync(string? correlationId)
        {
            var worker = Spawn(
                "last", CrashWorkerContract.Roles.Worker, CrashWorkerContract.CrashPoints.None, WaitingLease,
                clockAhead: correlationId is null ? CrashWorkerContract.Nap : TimeSpan.Zero);
            var waiting = Stopwatch.StartNew();
            var answered = correlationId is null;
            LedgerSnapshot? last = null;
            while (waiting.Elapsed < CompletionSlack)
            {
                Assert.False(worker.HasExited, $"The last worker died with exit code {worker.ExitCodeOrNull}.");
                if (!answered && worker.Output().Contains(CrashWorkerContract.WaitingMarker, StringComparison.Ordinal))
                {
                    await AnswerAsync(correlationId!);
                    answered = true;
                }

                last = await ReadLedgerAsync(FlowId);
                Assert.NotNull(last);
                Assert.True(last.DeadLetters == 0, "The run's wake-up was dead-lettered: only an operator could revive it now.");
                if (last is { State.Status: FlowRunStatus.Succeeded, QueuedJobs: 0 })
                {
                    Assert.Null(last.LeaseId);
                    return;
                }

                await Task.Delay(250);
            }

            Assert.Fail(
                $"Flow '{FlowId}' did not end within {CompletionSlack}: status {last?.State.Status}, attempts {last?.State.Attempts}, " +
                $"queued jobs {last?.QueuedJobs}, {(answered ? "answered" : "its last worker never waited for the answer")}.");
        }

        /// <summary>Plays the remote system, over the channel that the workers of this scenario share.</summary>
        private async Task AnswerAsync(string correlationId)
        {
            var services = new ServiceCollection();
            services.AddLogging();
            services.AddSingleton(_dataSource);
            services.AddAsyncResponse().WithPostgreSqlChannel(options => options.SchemaName = _schema);
            await using var provider = services.BuildServiceProvider();
            await provider.GetRequiredService<IAsyncResponsePublisher>().SetResponse(new CrashSuiteAnswer(), correlationId);
        }

        public async Task<LedgerSnapshot?> ReadLedgerAsync(string flowId)
        {
            var counts = _broker is null
                ? $"""
                   (SELECT count(*) FROM {Table(CrashWorkerContract.Tables.TransportMessages)} WHERE queue = @worker_queue),
                   (SELECT count(*) FROM {Table(CrashWorkerContract.Tables.TransportMessages)} WHERE queue = @dead_letter_queue)
                   """
                : "0::bigint, 0::bigint";
            await using var connection = await _dataSource.OpenConnectionAsync();
            await using var command = connection.CreateCommand();
            command.CommandText =
                $"""
                SELECT flow.state_json,
                       flow.lease_id,
                       flow.lease_expires_at_utc,
                       COALESCE(flow.lease_expires_at_utc > now(), false),
                       {counts}
                FROM {Table(CrashWorkerContract.Tables.FlowState)} AS flow
                WHERE flow.flow_id = @flow_id;
                """;
            command.Parameters.AddWithValue("flow_id", flowId);
            command.Parameters.AddWithValue("worker_queue", CrashWorkerContract.WorkerQueue);
            command.Parameters.AddWithValue("dead_letter_queue", DeadLetterQueue);

            await using var reader = await command.ExecuteReaderAsync();
            if (!await reader.ReadAsync())
                return null;

            // The ledger's wire format is plain System.Text.Json over the public FlowState shape.
            var state = JsonSerializer.Deserialize<FlowState>(reader.GetString(0))
                ?? throw new InvalidOperationException($"Flow '{flowId}' has a null ledger.");
            var (queued, dead) = _broker is null ? (reader.GetInt64(4), reader.GetInt64(5)) : await _broker.CountAsync();
            return new LedgerSnapshot(
                state,
                reader.IsDBNull(1) ? null : reader.GetString(1),
                reader.IsDBNull(2) ? null : reader.GetDateTime(2).ToUniversalTime(),
                reader.GetBoolean(3),
                queued,
                dead);
        }

        public async Task<long> CountQueuedJobsMentioningAsync(string text)
        {
            await using var connection = await _dataSource.OpenConnectionAsync();
            await using var command = connection.CreateCommand();
            command.CommandText =
                $"SELECT count(*) FROM {Table(CrashWorkerContract.Tables.TransportMessages)} WHERE position(@text in payload_json::text) > 0;";
            command.Parameters.AddWithValue("text", text);
            return (long)(await command.ExecuteScalarAsync())!;
        }

        public async Task<Effects> ReadEffectsAsync()
        {
            await using var connection = await _dataSource.OpenConnectionAsync();
            await using var command = connection.CreateCommand();
            command.CommandText = $"SELECT step, worker, executions FROM {Table(CrashWorkerContract.Tables.Effects)};";

            var executions = new Dictionary<(string, string), int>();
            await using var reader = await command.ExecuteReaderAsync();
            while (await reader.ReadAsync())
                executions[(reader.GetString(0), reader.GetString(1))] = reader.GetInt32(2);
            return new Effects(executions);
        }

        private async Task<List<LeaseAttempt>> ReadLeaseJournalAsync(string flowId)
        {
            await using var connection = await _dataSource.OpenConnectionAsync();
            await using var command = connection.CreateCommand();
            command.CommandText =
                $"SELECT worker, acquired, at FROM {Table(CrashWorkerContract.Tables.LeaseJournal)} WHERE flow_id = @flow_id ORDER BY id;";
            command.Parameters.AddWithValue("flow_id", flowId);

            var attempts = new List<LeaseAttempt>();
            await using var reader = await command.ExecuteReaderAsync();
            while (await reader.ReadAsync())
                attempts.Add(new LeaseAttempt(reader.GetString(0), reader.GetBoolean(1), reader.GetDateTime(2).ToUniversalTime()));
            return attempts;
        }

        private CrashWorkerProcess Spawn(string label, string role, string crashPoint, LeaseSettings lease, TimeSpan clockAhead = default)
        {
            var process = CrashWorkerProcess.Start(label, new Dictionary<string, string>(StringComparer.Ordinal)
            {
                [CrashWorkerContract.Env.ConnectionString] = _connectionString,
                [CrashWorkerContract.Env.Schema] = _schema,
                [CrashWorkerContract.Env.Role] = role,
                [CrashWorkerContract.Env.FlowId] = FlowId,
                [CrashWorkerContract.Env.Scenario] = _name,
                [CrashWorkerContract.Env.WorkerLabel] = label,
                [CrashWorkerContract.Env.CrashPoint] = crashPoint,
                [CrashWorkerContract.Env.LeaseDurationMs] = Milliseconds(lease.Duration),
                [CrashWorkerContract.Env.LeaseRenewIntervalMs] = Milliseconds(lease.RenewInterval),
                [CrashWorkerContract.Env.LockTimeoutMs] = Milliseconds(_waitsFor is null ? LockTimeout : WaitingLockTimeout),
                [CrashWorkerContract.Env.Transport] = _transport,
                [CrashWorkerContract.Env.TransportUrl] = _broker?.Url ?? "",
                [CrashWorkerContract.Env.WaitsFor] = _waitsFor ?? "",
                [CrashWorkerContract.Env.ClockAheadMs] = Milliseconds(clockAhead),
                [CrashWorkerContract.Env.MaxDeliveryAttempts] = MaxDeliveryAttempts.ToString(CultureInfo.InvariantCulture),
                [CrashWorkerContract.Env.RedeliveryDelayMs] = "5000",
                [CrashWorkerContract.Env.MaxLifetimeSeconds] = "300",
            });
            _processes.Add(process);
            return process;
        }

        private string Table(string name) => $"\"{_schema}\".\"{name}\"";

        private static string Milliseconds(TimeSpan value)
            => ((long)value.TotalMilliseconds).ToString(CultureInfo.InvariantCulture);

        public async ValueTask DisposeAsync()
        {
            foreach (var process in _processes)
                await process.DisposeAsync();

            try
            {
                await using var connection = await _dataSource.OpenConnectionAsync();
                await using var command = connection.CreateCommand();
                command.CommandText = $"DROP SCHEMA IF EXISTS \"{_schema}\" CASCADE;";
                await command.ExecuteNonQueryAsync();
            }
            catch (Exception ex) when (ex is NpgsqlException or InvalidOperationException)
            {
                _output.WriteLine($"Could not drop schema {_schema}: {ex.Message}");
            }

            try
            {
                if (_broker is not null)
                    await _broker.DeleteAsync();
            }
            catch (Exception ex)
            {
                _output.WriteLine($"Could not remove the {_transport} queues of {_schema}: {ex.Message}");
            }

            await _dataSource.DisposeAsync();
        }
    }

    /// <summary>A crash-worker subprocess with its stdout/stderr captured.</summary>
    private sealed class CrashWorkerProcess : IAsyncDisposable
    {
        private readonly Process _process;
        private readonly string _label;
        private readonly StringBuilder _output = new();

        private CrashWorkerProcess(Process process, string label)
        {
            _process = process;
            _label = label;
        }

        public bool HasExited => _process.HasExited;
        public int? ExitCodeOrNull => _process.HasExited ? _process.ExitCode : null;

        /// <summary>
        /// The worker in ITS OWN build output, stamped into this assembly by the EmbedCrashWorkerPath
        /// target — never <c>typeof(CrashWorkerContract).Assembly.Location</c>. The copy next to this
        /// test assembly shares a directory whose contents were decided by THIS project's conflict
        /// resolution against the ASP.NET Core shared framework, which the worker does not run on:
        /// on an SDK whose framework is as new as the Microsoft.Extensions packages, that directory
        /// lacks assemblies the worker needs, and every scenario died at startup on CI only.
        /// </summary>
        public static string WorkerAssemblyPath { get; } =
            typeof(DurableFlowAbruptCrashRecoveryTests).Assembly
                .GetCustomAttributes<AssemblyMetadataAttribute>()
                .FirstOrDefault(attribute => attribute.Key == "AsyncResponse.CrashWorkerPath")?.Value
            ?? throw new InvalidOperationException(
                "The integration test assembly carries no AsyncResponse.CrashWorkerPath metadata; the EmbedCrashWorkerPath target in its csproj did not run.");

        public static CrashWorkerProcess Start(string label, IReadOnlyDictionary<string, string> environment)
        {
            var assembly = WorkerAssemblyPath;
            var startInfo = new ProcessStartInfo
            {
                // The muxer that launched this test run when it says so, PATH otherwise.
                FileName = Environment.GetEnvironmentVariable("DOTNET_HOST_PATH") is { Length: > 0 } host && File.Exists(host) ? host : "dotnet",
                WorkingDirectory = Path.GetDirectoryName(assembly)!,
                RedirectStandardOutput = true,
                RedirectStandardError = true,
                UseShellExecute = false,
                CreateNoWindow = true,
            };
            startInfo.ArgumentList.Add(assembly);
            foreach (var (name, value) in environment)
                startInfo.Environment[name] = value;

            var process = new Process { StartInfo = startInfo };
            var worker = new CrashWorkerProcess(process, label);
            process.OutputDataReceived += (_, line) => worker.Append(line.Data);
            process.ErrorDataReceived += (_, line) => worker.Append(line.Data);
            process.Start();
            process.BeginOutputReadLine();
            process.BeginErrorReadLine();
            return worker;
        }

        public async Task<int> WaitForExitAsync(TimeSpan timeout)
        {
            using var cancellation = new CancellationTokenSource(timeout);
            try
            {
                // Completes only after both redirected streams reached end-of-file, so the
                // transcript is whole by the time a caller asserts on it.
                await _process.WaitForExitAsync(cancellation.Token);
            }
            catch (OperationCanceledException)
            {
                Kill();
                Assert.Fail($"The {_label} subprocess was still running after {timeout} and was killed.");
            }

            return _process.ExitCode;
        }

        public string Output()
        {
            lock (_output)
                return _output.ToString();
        }

        public string Transcript()
            => $"----- {_label} (pid {SafeId()}, exit {ExitCodeOrNull?.ToString(CultureInfo.InvariantCulture) ?? "running"}) -----{Environment.NewLine}{Output()}";

        public void Kill()
        {
            try
            {
                if (!_process.HasExited)
                    _process.Kill(entireProcessTree: true);
            }
            catch (Exception ex) when (ex is InvalidOperationException or System.ComponentModel.Win32Exception)
            {
                // Already gone.
            }
        }

        /// <summary>Kills the process if it is still running and waits (bounded) for it to be gone.</summary>
        public async Task StopAsync()
        {
            Kill();
            try
            {
                using var cancellation = new CancellationTokenSource(TimeSpan.FromSeconds(10));
                await _process.WaitForExitAsync(cancellation.Token);
            }
            catch (OperationCanceledException)
            {
                // Nothing more to do for a process the OS will not reap in ten seconds.
            }
        }

        public async ValueTask DisposeAsync()
        {
            await StopAsync();
            _process.Dispose();
        }

        private void Append(string? line)
        {
            if (line is null)
                return;

            lock (_output)
                _output.AppendLine(line);
        }

        private string SafeId()
        {
            try
            {
                return _process.Id.ToString(CultureInfo.InvariantCulture);
            }
            catch (InvalidOperationException)
            {
                return "?";
            }
        }
    }
}
