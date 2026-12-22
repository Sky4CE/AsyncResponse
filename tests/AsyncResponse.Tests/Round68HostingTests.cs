using AsyncResponse.Testing;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Xunit;

namespace AsyncResponse.Tests;

/// <summary>
/// Round 68, hosting: what a host says when a mandatory registration is missing, and what the recovery
/// watchdog and its health check make of a failed scan.
/// </summary>
public sealed class Round68HostingTests
{
    /// <summary>Ends a hang; no test waits for it.</summary>
    private static readonly TimeSpan Guard = TimeSpan.FromSeconds(30);

    /// <summary>
    /// The host constructs every hosted service before it starts the first one, so a broker transport's
    /// subscribers (they take the ingress) or an application's own service (the builder) are built before the
    /// startup validator can say what is missing. Before, the start failed on "unable to resolve
    /// IRawAsyncResponsePublisher", an internal interface.
    /// </summary>
    [Theory]
    [InlineData("ingress", false)]
    [InlineData("ingress", true)]
    [InlineData("builder", false)]
    [InlineData("builder", true)]
    public async Task WithoutAChannel_AHostedServiceThatNeedsOne_FailsOnTheSetupGuidance(string needs, bool validateOnBuild)
    {
        var failure = await HostStartFailureAsync(
            builder =>
            {
                builder.WithInMemoryTransport().WithInMemoryDurableFlows();
                if (needs == "ingress")
                    builder.Services.AddHostedService<HostedConsumer<IAsyncResponseIngress>>();
                else
                    builder.Services.AddHostedService<HostedConsumer<IAsyncResponseBuilder>>();
            },
            validateOnBuild);

        Assert.Contains("no response channel registered", failure.Message, StringComparison.Ordinal);
        Assert.Contains(".WithInMemoryChannel()", failure.Message, StringComparison.Ordinal);
    }

    /// <summary>The scheduler is a hosted service too, and takes what only a flow store registers. Before, the start failed on "unable to resolve IDurableFlows".</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AScheduledFlowWithoutAFlowStore_FailsOnTheSetupGuidance(bool validateOnBuild)
    {
        var failure = await HostStartFailureAsync(
            builder =>
            {
                builder.Services.AddSingleton<StepRecorder>();
                builder.WithInMemoryChannel().WithInMemoryTransport();
                Schedule(builder, "nightly");
            },
            validateOnBuild);

        Assert.Contains("no durable-flow state store registered", failure.Message, StringComparison.Ordinal);
        Assert.Contains(".WithInMemoryDurableFlows()", failure.Message, StringComparison.Ordinal);
    }

    /// <summary>One scheduler runs every schedule, however many are registered. (Pins the registration; the old code passes.)</summary>
    [Fact]
    public async Task SeveralSchedules_ShareOneScheduler()
    {
        var services = Services();
        var builder = services.AddAsyncResponse().WithInMemoryChannel().WithInMemoryTransport().WithInMemoryDurableFlows();
        Schedule(builder, "nightly");
        Schedule(builder, "weekly");
        await using var provider = services.BuildServiceProvider();

        Assert.Single(provider.GetServices<IHostedService>(), static service => service is ScheduledFlowService);
    }

    /// <summary>
    /// A store's own exception can override Message badly. Read as it was, a getter that throws escaped the
    /// watchdog, which by default stops the whole host; one that returns null left a snapshot with neither
    /// report nor error, on which the health check threw.
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AFailedScanWithABrokenMessage_IsReported_AndTheWatchdogGoesOn(bool returnsNull)
    {
        var clock = new VirtualTimeProvider();
        var state = new AsyncResponseWatchdogState();
        var watchdog = new AsyncResponseWatchdog(
            [new FailingScanner(new BrokenMessageException(returnsNull))],
            [],
            state,
            Microsoft.Extensions.Options.Options.Create(new AsyncResponseOptions
            {
                Watchdog = new AsyncResponseWatchdogOptions { StartupDelay = TimeSpan.Zero, IntervalJitter = TimeSpan.Zero }
            }),
            NullLogger<AsyncResponseWatchdog>.Instance,
            clock);
        await watchdog.StartAsync(CancellationToken.None);
        try
        {
            // Either the wait for the next scan is armed, or the service has ended.
            var started = TimeProvider.System.GetTimestamp();
            while (clock.NextTimerDueAt is null && watchdog.ExecuteTask is { IsCompleted: false })
            {
                Assert.True(TimeProvider.System.GetElapsedTime(started) < Guard, "the watchdog never finished its first scan");
                await Task.Delay(1);
            }

            Assert.False(watchdog.ExecuteTask!.IsCompleted, "the failure escaped the watchdog");
            Assert.Equal(nameof(BrokenMessageException), state.Latest?.Error);
            var health = AsyncResponseRecoveryHealthCheck.Evaluate(state.Latest, state.Activation, clock.GetUtcNow().UtcDateTime);
            Assert.Equal(HealthStatus.Degraded, health.Status);
            Assert.Contains(nameof(BrokenMessageException), health.Description, StringComparison.Ordinal);
        }
        finally
        {
            await watchdog.StopAsync(CancellationToken.None);
        }
    }

    /// <summary>The snapshot is public, so another publisher can leave both out. Before, the health check threw on it.</summary>
    [Fact]
    public void ASnapshotWithNeitherReportNorError_ReadsDegraded()
    {
        var now = VirtualTimeProvider.DefaultStartTime.UtcDateTime;

        var health = AsyncResponseRecoveryHealthCheck.Evaluate(
            new AsyncResponseWatchdogSnapshot(now, TimeSpan.FromHours(6), Report: null, Error: null),
            activation: null,
            now);

        Assert.Equal(HealthStatus.Degraded, health.Status);
    }

    /// <summary>What starting a host does first: construct every hosted service — in Development on a provider that was validated when it was built.</summary>
    private static async Task<InvalidOperationException> HostStartFailureAsync(Action<AsyncResponseRegistrationBuilder> configure, bool validateOnBuild)
    {
        var services = Services();
        configure(services.AddAsyncResponse());
        await using var provider = services.BuildServiceProvider(
            new ServiceProviderOptions { ValidateOnBuild = validateOnBuild, ValidateScopes = validateOnBuild });

        return Assert.Throws<InvalidOperationException>(() => provider.GetServices<IHostedService>().ToArray());
    }

    private static ServiceCollection Services()
    {
        var services = new ServiceCollection();
        services.AddSingleton(typeof(ILogger<>), typeof(NullLogger<>));
        return services;
    }

    private static void Schedule(AsyncResponseRegistrationBuilder builder, string name)
        => builder.WithScheduledFlow<NightlyReportFlow, ReportInput>(name, "0 6 * * *", occurrence => new ReportInput(occurrence));

    private sealed class HostedConsumer<TService>(TService service) : IHostedService where TService : class
    {
        public TService Service { get; } = service;

        public Task StartAsync(CancellationToken cancellationToken) => Task.CompletedTask;

        public Task StopAsync(CancellationToken cancellationToken) => Task.CompletedTask;
    }

    private sealed class FailingScanner(Exception failure) : IRecoveryStateScanner
    {
        public IAsyncEnumerable<RecoveryState> ScanAsync(CancellationToken cancellationToken = default) => throw failure;
    }

    private sealed class BrokenMessageException(bool returnsNull) : Exception
    {
        public override string Message => returnsNull ? null! : throw new InvalidOperationException("this exception has no message either");
    }
}
