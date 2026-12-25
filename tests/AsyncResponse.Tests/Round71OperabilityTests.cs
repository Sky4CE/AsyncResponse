using System.Diagnostics.Metrics;
using System.Reflection;
using System.Runtime.CompilerServices;
using AsyncResponse.Testing;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Npgsql;
using Xunit;

namespace AsyncResponse.Tests;

/// <summary>
/// What tells an operator that a host does not do its work: the health check over its subscribers, the level of their log
/// lines, the size metric of the ledgers, and the recovery watchdog.
/// </summary>
public sealed class Round71OperabilityTests
{
    private static readonly TimeSpan HangGuard = TimeSpan.FromSeconds(30);
    private static readonly Assembly Transport = typeof(AsyncResponse.Transports.NATS.NatsAsyncResponseTransportOptions).Assembly;

    private readonly VirtualTimeProvider _clock = new();

    // ------------------------------------------------------------------------------- the health check over the subscribers

    private static async Task<HealthReportEntry> CheckAsync(SubscriberStates states, Action<IHealthChecksBuilder>? add = null)
    {
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddSingleton(states);
        var checks = services.AddHealthChecks();
        if (add is null)
            checks.AddAsyncResponseSubscriberCheck();
        else
            add(checks);
        await using var provider = services.BuildServiceProvider();
        return Assert.Single((await provider.GetRequiredService<HealthCheckService>().CheckHealthAsync()).Entries).Value;
    }

    [Fact]
    public async Task ASubscriberThatReceivesNothing_DegradesTheHost_OnceThatTakesTooLong()
    {
        var states = new SubscriberStates(timeProvider: _clock);
        using var worker = states.Add("rabbitmq", "worker", "jobs");
        using var response = states.Add("rabbitmq", "response", "answers");
        response.Receiving();

        // Its broker has never answered: a minute is what a slow start may take.
        _clock.Advance(TimeSpan.FromMinutes(1));
        Assert.Equal(HealthStatus.Healthy, (await CheckAsync(states)).Status);
        _clock.Advance(TimeSpan.FromSeconds(1));
        var starting = await CheckAsync(states);
        Assert.Equal(HealthStatus.Degraded, starting.Status);
        Assert.Contains("rabbitmq", starting.Description, StringComparison.Ordinal);
        Assert.Contains("jobs", starting.Description, StringComparison.Ordinal);
        Assert.DoesNotContain("answers", starting.Description, StringComparison.Ordinal);

        worker.Receiving();
        _clock.Advance(TimeSpan.FromDays(1));
        Assert.Equal(HealthStatus.Healthy, (await CheckAsync(states)).Status);

        // It fails again and again: what counts is the first time.
        worker.Failed();
        _clock.Advance(TimeSpan.FromSeconds(40));
        worker.Failed();
        Assert.Equal(HealthStatus.Healthy, (await CheckAsync(states)).Status);
        _clock.Advance(TimeSpan.FromSeconds(40));
        worker.Failed();
        Assert.Equal(HealthStatus.Degraded, (await CheckAsync(states)).Status);

        // On purpose: the host has not started, or it is stopping.
        worker.Paused();
        _clock.Advance(TimeSpan.FromHours(1));
        Assert.Equal(HealthStatus.Healthy, (await CheckAsync(states)).Status);
    }

    /// <summary>Only a restart helps, and that is what a failing liveness check brings. So this one is never just Degraded.</summary>
    [Fact]
    public async Task ASubscriberThatHasGivenUp_IsUnhealthy()
    {
        var states = new SubscriberStates(timeProvider: _clock);
        using var worker = states.Add("nats", "worker", "jobs");
        worker.Receiving();
        worker.GaveUp();

        var given = await CheckAsync(states);

        Assert.Equal(HealthStatus.Unhealthy, given.Status);
        Assert.Contains("restart", given.Description, StringComparison.OrdinalIgnoreCase);
    }

    [Fact]
    public async Task MoreWaitingFlowsThanTheSubscriberIsSetUpFor_DegradeTheHost()
    {
        var states = new SubscriberStates(timeProvider: _clock);
        using var worker = states.Add("aws_sqs", "worker", "jobs");
        worker.Receiving();
        var waiting = 256;
        (worker.CountWaitingFlows, worker.WaitingLimit) = (() => waiting, 256);
        Assert.Equal(HealthStatus.Healthy, (await CheckAsync(states)).Status);

        waiting = 257;
        var crowded = await CheckAsync(states);
        Assert.Equal(HealthStatus.Degraded, crowded.Status);
        Assert.Contains("257", crowded.Description, StringComparison.Ordinal);
        Assert.Contains("MaxWaitingJobs", crowded.Description, StringComparison.Ordinal);

        // With a limit of zero the application wants every wait to hold up the queue.
        worker.WaitingLimit = 0;
        Assert.Equal(HealthStatus.Healthy, (await CheckAsync(states)).Status);
    }

    [Fact]
    public async Task TheSubscriberCheck_TakesItsOwnNameStatusSilenceAndTags()
    {
        var states = new SubscriberStates(timeProvider: _clock);
        using var worker = states.Add("kafka", "worker", "jobs");
        _clock.Advance(TimeSpan.FromSeconds(11));
        static void Add(IHealthChecksBuilder checks)
            => checks.AddAsyncResponseSubscriberCheck("queues", HealthStatus.Unhealthy, TimeSpan.FromSeconds(10), ["ready"]);

        var silent = await CheckAsync(states, Add);

        Assert.Equal(HealthStatus.Unhealthy, silent.Status);
        Assert.Equal(["ready"], silent.Tags);
        Assert.Equal(HealthStatus.Healthy, (await CheckAsync(states)).Status);
        Assert.Throws<ArgumentOutOfRangeException>(() => new ServiceCollection().AddHealthChecks().AddAsyncResponseSubscriberCheck(maxSilence: TimeSpan.Zero));
    }

    [Fact]
    public async Task AHostWithoutASubscriber_IsHealthy()
        => Assert.Equal(HealthStatus.Healthy, (await CheckAsync(new SubscriberStates(timeProvider: _clock))).Status);

    /// <summary>A real subscriber service and a database that refuses every connection, as after a changed password or address.</summary>
    [Fact]
    public async Task AHostThatCannotReachItsDatabase_IsDegraded_AndItsGaugeReadsZero()
    {
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddSingleton(NpgsqlDataSource.Create("Host=127.0.0.1;Port=1;Username=x;Password=x;Database=x;Timeout=5;Pooling=false"));
        services.AddHealthChecks().AddAsyncResponseSubscriberCheck(maxSilence: TimeSpan.FromMilliseconds(200));
        services.AddAsyncResponse().WithInMemoryChannel().WithInMemoryDurableFlows().WithPostgreSqlTransport(_ => { });
        await using var provider = services.BuildServiceProvider();
        var subscribers = provider.GetServices<IHostedService>().Where(service => service.GetType().Name.Contains("Subscriber", StringComparison.Ordinal)).ToArray();
        Assert.Equal(2, subscribers.Length);
        foreach (var subscriber in subscribers)
            await subscriber.StartAsync(CancellationToken.None);

        try
        {
            var health = provider.GetRequiredService<HealthCheckService>();
            var giveUp = DateTime.UtcNow + HangGuard;
            var report = await health.CheckHealthAsync();
            while (report.Status is HealthStatus.Healthy || !Says(report, "worker") || !Says(report, "response"))
            {
                Assert.True(DateTime.UtcNow < giveUp, $"The host is {report.Status} while nothing answers it: {report.Entries.Single().Value.Description}");
                await Task.Delay(20);
                report = await health.CheckHealthAsync();
            }

            Assert.Equal(HealthStatus.Degraded, report.Status);
            Assert.Equal(0, Connected("postgresql", "worker"));
            Assert.Equal(0, Connected("postgresql", "response"));
        }
        finally
        {
            foreach (var subscriber in subscribers)
                await subscriber.StopAsync(CancellationToken.None).WaitAsync(HangGuard);
        }

        static bool Says(HealthReport report, string what) => report.Entries.Single().Value.Description?.Contains(what, StringComparison.Ordinal) ?? false;
    }

    internal static int? Connected(string transport, string role)
    {
        int? connected = null;
        using var listener = new MeterListener();
        listener.InstrumentPublished = static (instrument, listener) =>
        {
            if (instrument.Meter.Name == AsyncResponseDiagnostics.MeterName && instrument.Name == "asyncresponse.subscriber.connected")
                listener.EnableMeasurementEvents(instrument);
        };
        listener.SetMeasurementEventCallback<int>((_, value, tags, _) =>
        {
            var matching = 0;
            foreach (var tag in tags)
            {
                if ((tag.Key == "transport" && Equals(tag.Value, transport)) || (tag.Key == "role" && Equals(tag.Value, role)))
                    matching++;
            }

            if (matching == 2)
                connected = value;
        });
        listener.Start();
        listener.RecordObservableInstruments();
        return connected;
    }

    // ------------------------------------------------------------------------------- what a subscriber reports of itself

    /// <summary>
    /// Past the start gate its broker owes an answer. Some clients never fail on a broker that is out of reach, and a
    /// subscriber that still counted as paused would be healthy for good.
    /// </summary>
    [Fact]
    public async Task AWorkerSubscriber_ThatWaitedForTheApplicationToStart_CountsAsStartingAfterThat()
    {
        using var started = new CancellationTokenSource();
        var states = new SubscriberStates(timeProvider: _clock);
        using var state = states.Add("kafka", "worker", "jobs");
        var gate = Activator.CreateInstance(
            Transport.GetType("AsyncResponse.Transports.WorkerIntakeGate", throwOnError: true)!, [new Lifetime(started.Token), states])!;
        var opens = (Task)gate.GetType().GetMethod("WaitUntilOpenAsync")!.Invoke(gate, [state, new CollectingLogger(), _clock, CancellationToken.None])!;
        Assert.Equal(SubscriberCondition.Paused, state.Condition);
        _clock.Advance(TimeSpan.FromSeconds(20));

        await started.CancelAsync();
        await opens.WaitAsync(HangGuard);

        Assert.Equal(SubscriberCondition.Starting, state.Condition);
        Assert.Equal(TimeSpan.Zero, state.InThisConditionFor);
    }

    private sealed class Lifetime(CancellationToken started) : IHostApplicationLifetime
    {
        public CancellationToken ApplicationStarted => started;
        public CancellationToken ApplicationStopping => CancellationToken.None;
        public CancellationToken ApplicationStopped => CancellationToken.None;

        public void StopApplication()
        {
        }
    }

    /// <summary>Runs the supervisor on the virtual clock and returns the levels it asked for, one per failure.</summary>
    private async Task<List<LogLevel>> SuperviseAsync(SubscriberState? state, int attempts, Action attempt)
    {
        var levels = new List<LogLevel>();
        var run = Transport.GetType("AsyncResponse.Transports.SubscriberSupervisor", throwOnError: true)!.GetMethod("RunAsync", BindingFlags.Public | BindingFlags.Static)!;
        await ((Task)run.Invoke(
            null,
            [
                (Func<CancellationToken, Task>)(_ =>
                {
                    if (attempts-- == 0)
                        return Task.CompletedTask;
                    attempt();
                    throw new TimeoutException("no answer");
                }),
                CancellationToken.None,
                (Func<int, TimeSpan>)(_ => TimeSpan.Zero),
                (Action<LogLevel, Exception, TimeSpan>)((level, _, _) => levels.Add(level)),
                TimeSpan.FromSeconds(5),
                _clock,
                state
            ])!).WaitAsync(HangGuard);
        return levels;
    }

    /// <summary>
    /// A firewall that swallows every packet: each attempt takes longer to fail than the longest pause between two, and was no
    /// healthy run for all that.
    /// </summary>
    [Fact]
    public async Task ASubscriberWhoseAttemptsTakeLongToFail_IsAnErrorAfterThreeMinutes()
    {
        var states = new SubscriberStates(timeProvider: _clock);
        using var state = states.Add("postgresql", "worker", "jobs");
        state.Receiving();

        var levels = await SuperviseAsync(state, attempts: 6, () => _clock.Advance(TimeSpan.FromMinutes(1)));

        Assert.Equal([LogLevel.Warning, LogLevel.Warning, LogLevel.Warning, LogLevel.Error, LogLevel.Error, LogLevel.Error], levels);
    }

    /// <summary>
    /// It has failed once, long work has then taken every place, and its next receive fails as well. Nobody knows of an outage
    /// that has lasted for all that time.
    /// </summary>
    [Fact]
    public async Task AFailureAfterALongPauseForWork_IsAWarningLikeAnyFirstOne()
    {
        var states = new SubscriberStates(timeProvider: _clock);
        using var state = states.Add("redis", "worker", "jobs");
        var attempt = 0;

        var levels = await SuperviseAsync(state, attempts: 2, () =>
        {
            if (++attempt == 1)
                return;

            state.Paused();
            _clock.Advance(TimeSpan.FromMinutes(20));
            state.Starting();
        });

        Assert.Equal([LogLevel.Warning, LogLevel.Warning], levels);
    }

    /// <summary>Its broker answers each time, and each time it ends at once: that goes nowhere either.</summary>
    [Fact]
    public async Task ASubscriberThatIsCutOffAgainAsSoonAsItReceives_IsAnErrorAfterThreeMinutes()
    {
        var states = new SubscriberStates(timeProvider: _clock);
        using var state = states.Add("rabbitmq", "worker", "jobs");

        var levels = await SuperviseAsync(state, attempts: 100, () =>
        {
            state.Receiving();
            _clock.Advance(TimeSpan.FromSeconds(2));
        });

        Assert.Equal(LogLevel.Warning, levels[0]);
        Assert.Equal(LogLevel.Error, levels[^1]);
    }

    // ------------------------------------------------------------------------------- the size of the ledgers

    /// <summary>
    /// With the default buckets of OpenTelemetry every ledger past 10,000 bytes is in the last one, and the limits that the
    /// histogram is there to help with begin at 262,144.
    /// </summary>
    [Fact]
    public void TheLedgerSizes_ComeWithBucketsThatReachTheLimitsTheyAreReadFor()
    {
        IReadOnlyList<long>? buckets = null;
        _ = AsyncResponseDiagnostics.FlowStateCheckpointsMeasured; // creates the instruments
        using var listener = new MeterListener();
        listener.InstrumentPublished = (instrument, _) =>
        {
            if (instrument is Histogram<long> { Name: "asyncresponse.flow_state.checkpoint.size" } histogram && histogram.Meter.Name == AsyncResponseDiagnostics.MeterName)
                buckets = histogram.Advice?.HistogramBucketBoundaries;
        };
        listener.Start();

        Assert.NotNull(buckets);
        Assert.Equal(buckets.Order(), buckets);
        Assert.Contains(new DurableFlowOptions().LedgerSizeWarningBytes!.Value, buckets);
        Assert.True(buckets[^1] >= 15_000_000, $"the last bucket begins at {buckets[^1]}");
    }

    // ------------------------------------------------------------------------------- the recovery watchdog

    private static readonly TimeSpan Interval = TimeSpan.FromHours(6);

    /// <summary>A store whose scans are scripted: each gets its number, from 1. Nobody waits for any registration.</summary>
    private sealed class Store(Func<int, IEnumerable<RecoveryState>> scan) : IRecoveryStateScanner, IActiveSubscriberProbe
    {
        private int _scans;

        public async IAsyncEnumerable<RecoveryState> ScanAsync([EnumeratorCancellation] CancellationToken cancellationToken = default)
        {
            await Task.Yield();
            foreach (var state in scan(Interlocked.Increment(ref _scans)))
                yield return state;
        }

        public ValueTask<long> CountActiveSubscribersAsync(string correlationId, CancellationToken cancellationToken = default) => new(0L);
    }

    private AsyncResponseWatchdog Watch(Store store, AsyncResponseWatchdogState state, CapturingLogger<AsyncResponseWatchdog> log, TimeSpan? interval = null)
        => new(
            [store],
            [store],
            state,
            Options.Create(new AsyncResponseOptions
            {
                Watchdog = new AsyncResponseWatchdogOptions { Interval = interval ?? Interval, IntervalJitter = TimeSpan.Zero }
            }),
            log,
            _clock);

    /// <summary>Lets the watchdog's pause run out, waits for what the next scan publishes, and returns how long the pause was.</summary>
    private async Task<TimeSpan> NextScanAsync(AsyncResponseWatchdogState state)
    {
        var before = state.Latest;
        var from = _clock.GetUtcNow();
        await VirtualClockSteps.UntilAsync(() => _clock.NextTimerDueAt is not null, "the watchdog has armed no pause");
        _clock.AdvanceTo(_clock.NextTimerDueAt!.Value);
        await VirtualClockSteps.UntilAsync(() => !ReferenceEquals(state.Latest, before), "the watchdog has not scanned");
        return _clock.GetUtcNow() - from;
    }

    private HealthStatus Health(AsyncResponseWatchdogState state)
        => AsyncResponseRecoveryHealthCheck.Evaluate(state.Latest, state.Activation, _clock.GetUtcNow().UtcDateTime).Status;

    /// <summary>
    /// A failover takes seconds, and a scan needs only one of them at the wrong moment. An alert on it that stands for six
    /// hours teaches people to ignore it, and nobody looks for stuck flows meanwhile.
    /// </summary>
    [Fact]
    public async Task AScanThatFails_IsRepeatedSoon_AndTheHostIsHealthyAgainAfterTheFirstThatWorks()
    {
        var state = new AsyncResponseWatchdogState();
        using var watchdog = Watch(new Store(scan => scan is 1 or 3 ? throw new IOException("failover") : []), state, new CapturingLogger<AsyncResponseWatchdog>());
        await watchdog.StartAsync(CancellationToken.None);
        await NextScanAsync(state);
        Assert.Equal(HealthStatus.Degraded, Health(state));

        var repeated = await NextScanAsync(state);
        Assert.InRange(repeated, TimeSpan.FromSeconds(30), TimeSpan.FromMinutes(3));
        Assert.Equal(HealthStatus.Healthy, Health(state));

        // From there on as ever, and after the next failure as after the first.
        Assert.Equal(Interval, await NextScanAsync(state));
        Assert.Equal(HealthStatus.Degraded, Health(state));
        Assert.Equal(repeated, await NextScanAsync(state));
        Assert.Equal(HealthStatus.Healthy, Health(state));
        await watchdog.StopAsync(CancellationToken.None);
    }

    [Fact]
    public async Task AStoreThatCanNeverBeScanned_IsAskedLessAndLessOften_UpToTheInterval()
    {
        var state = new AsyncResponseWatchdogState();
        var log = new CapturingLogger<AsyncResponseWatchdog>();
        using var watchdog = Watch(new Store(_ => throw new NotSupportedException("no scan")), state, log);
        await watchdog.StartAsync(CancellationToken.None);
        await NextScanAsync(state);
        var from = _clock.GetUtcNow();
        var pauses = new List<TimeSpan>();
        while (_clock.GetUtcNow() - from < TimeSpan.FromHours(24))
            pauses.Add(await NextScanAsync(state));

        Assert.Equal(pauses.Order(), pauses);
        Assert.Equal(Interval, pauses[^1]);
        Assert.InRange(log.Entries.Count(entry => entry.Level >= LogLevel.Warning), 4, 15);
        await watchdog.StopAsync(CancellationToken.None);
    }

    /// <summary>A failed scan is never repeated later than an ordinary one would come.</summary>
    [Fact]
    public async Task WithAnIntervalShorterThanTheFirstPause_TheIntervalCounts()
    {
        var state = new AsyncResponseWatchdogState();
        using var watchdog = Watch(new Store(_ => throw new IOException("away")), state, new CapturingLogger<AsyncResponseWatchdog>(), interval: TimeSpan.FromSeconds(10));
        await watchdog.StartAsync(CancellationToken.None);
        await NextScanAsync(state);

        Assert.Equal(TimeSpan.FromSeconds(10), await NextScanAsync(state));
        Assert.Equal(TimeSpan.FromSeconds(10), await NextScanAsync(state));
        await watchdog.StopAsync(CancellationToken.None);
    }

    /// <summary>A partner that stops answering for a day leaves one of them per request, and every replica scans them all.</summary>
    [Fact]
    public async Task AThousandStaleRegistrations_AreSummedUp_AndTheOldestAreNamed()
    {
        var now = _clock.GetUtcNow().UtcDateTime;
        var registered = Enumerable.Range(0, 1000)
            .Select(place => place * 7919 % 1000) // in no order, as a store hands them out
            .Select(age => new RecoveryState
            {
                RegistrationId = Guid.NewGuid(),
                CorrelationId = $"stale-{age}-",
                RegisteredAtUtc = now - TimeSpan.FromDays(2) - TimeSpan.FromMinutes(age)
            })
            .ToArray();
        var state = new AsyncResponseWatchdogState();
        var log = new CapturingLogger<AsyncResponseWatchdog>();
        using var watchdog = Watch(new Store(_ => registered), state, log);
        await watchdog.StartAsync(CancellationToken.None);
        await NextScanAsync(state);
        await watchdog.StopAsync(CancellationToken.None);

        var about = log.Entries.Where(entry => entry.Message.Contains("stale", StringComparison.OrdinalIgnoreCase) && !entry.Message.Contains("threshold", StringComparison.Ordinal)).ToArray();
        Assert.InRange(about.Length, 2, 25);
        var oldest = Enumerable.Range(0, 20).Select(place => $"stale-{999 - place}-").ToArray();
        Assert.Equal(oldest, about.SelectMany(entry => oldest.Where(id => entry.Message.Contains(id, StringComparison.Ordinal))));
        Assert.Contains(about, entry => entry.Level is LogLevel.Warning && entry.Message.Contains("980 more", StringComparison.Ordinal));

        // The report has them all, the oldest first, and the health check names the first ten.
        Assert.Equal(1000, state.Latest!.Report!.StaleEntries.Count);
        var listed = Assert.IsType<List<AsyncResponseStaleRecoveryEntry>>(
            AsyncResponseRecoveryHealthCheck.Evaluate(state.Latest, state.Activation, now).Data["staleEntries"]);
        Assert.Equal(oldest[..10], listed.Select(entry => entry.CorrelationId));
    }
}
