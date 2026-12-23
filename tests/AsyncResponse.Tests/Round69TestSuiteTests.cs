using AsyncResponse.Conformance;
using AsyncResponse.DurableFlows.Sqlite;
using Microsoft.Data.Sqlite;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using System.Diagnostics;
using Xunit;
using static AsyncResponse.IntegrationTests.FlowStoreContract;

namespace AsyncResponse.Tests;

/// <summary>
/// The shared test suites' own machinery, where a mistake makes other tests unable to fail: what the
/// matrix harness does with a host that does not stop cleanly and with what that host logged, and the
/// flow-store contract on the two stores that need no container.
/// </summary>
public sealed class Round69TestSuiteTests
{
    private static readonly TimeSpan HangGuard = TimeSpan.FromSeconds(30);

    [Fact]
    public async Task AServiceThatFailsToStop_IsHeldAgainstTheTest_AndTheRestIsStillCleanedUp()
    {
        var disposed = new DisposalProbe();
        var harness = await StartAsync(services => services
            .AddSingleton(_ => disposed)
            .AddHostedService<ThrowsWhenStopped>());

        await harness.DisposeAsync();

        // Taken, so that it does not fail this test as well.
        var failure = Assert.Single(CleanupFailures.Take());
        Assert.Contains($"{nameof(ThrowsWhenStopped)} failed to stop", failure, StringComparison.Ordinal);
        Assert.Contains("the stop went wrong", failure, StringComparison.Ordinal);
        Assert.True(disposed.Disposed);
    }

    [Fact]
    public async Task ASubscriberThatFailsWhileItDrains_IsHeldAgainstTheTest()
    {
        // Every subscriber is a BackgroundService, and that one's StopAsync does not throw what its
        // ExecuteAsync did.
        var harness = await StartAsync(services => services.AddHostedService<FailsWhileDraining>());

        await harness.DisposeAsync();

        var failure = Assert.Single(CleanupFailures.Take());
        Assert.Contains(nameof(FailsWhileDraining), failure, StringComparison.Ordinal);
        Assert.Contains("the drain went wrong", failure, StringComparison.Ordinal);
    }

    [Fact]
    public async Task AServiceWhoseDisposalThrows_IsHeldAgainstTheTest()
    {
        var harness = await StartAsync(services => services.AddSingleton<ThrowsWhenDisposed>());
        harness.Provider.GetRequiredService<ThrowsWhenDisposed>();

        await harness.DisposeAsync();

        Assert.Contains("the disposal went wrong", Assert.Single(CleanupFailures.Take()), StringComparison.Ordinal);
    }

    [Fact]
    public async Task AStopThatOutlivesItsBudget_IsAFailure_AndSoIsOneThatIgnoresItsToken()
    {
        var budget = TimeSpan.FromMilliseconds(50);
        using var drainsForever = new DrainsForever();
        await drainsForever.StartAsync(CancellationToken.None);
        // A BackgroundService that is stopped before its loop has been scheduled never runs it.
        await drainsForever.Running.WaitAsync(HangGuard);

        // On a slow machine twice this budget is over before a stop that heeds its token has returned.
        var slow = await MatrixHarness.StopAsync(drainsForever, budget, hardLimit: HangGuard);
        var deaf = await MatrixHarness.StopAsync(new NeverStops(), budget).WaitAsync(HangGuard);

        Assert.Contains($"{nameof(DrainsForever)} did not stop within", slow, StringComparison.Ordinal);
        Assert.Contains($"{nameof(NeverStops)} failed to stop", deaf, StringComparison.Ordinal);
    }

    [Fact]
    public async Task WhatAHostLogged_IsPrintedWithTheTest()
    {
        var harness = await StartAsync(services => services.AddHostedService<LogsTwice>());

        await harness.DisposeAsync();

        Assert.Contains("2 x Warning", TestContext.Current.TestOutputHelper!.Output, StringComparison.Ordinal);
        Assert.Contains("the broker is not answering", TestContext.Current.TestOutputHelper.Output, StringComparison.Ordinal);
    }

    /// <summary>
    /// The contract itself runs here too, so that a mistake in it shows without Docker. The container
    /// batches run it on the other eight stores.
    /// </summary>
    [Fact]
    public Task TheFlowStoreContract_HoldsInMemory()
        => AssertStoreContractAsync(new InMemoryFlowStateStore());

    /// <inheritdoc cref="TheFlowStoreContract_HoldsInMemory"/>
    [Fact]
    public async Task TheFlowStoreContract_HoldsOnSqlite()
    {
        var path = Path.Combine(Path.GetTempPath(), $"ar-flow-contract-{Guid.NewGuid():N}.db");
        var options = Options.Create(new SqliteDurableFlowOptions { ConnectionString = $"Data Source={path}" });
        try
        {
            await AssertStoreContractAsync(new SqliteFlowStateStore(options), openAnother: () => new SqliteFlowStateStore(options));
        }
        finally
        {
            // Windows does not delete a file while a pooled connection has it open. What is left behind in
            // the temporary folder is no reason to fail the test.
            SqliteConnection.ClearPool(new SqliteConnection(options.Value.ConnectionString));
            foreach (var file in new[] { path, path + "-wal", path + "-shm" })
            {
                try
                {
                    File.Delete(file);
                }
                catch (IOException)
                {
                }
            }
        }
    }

    private static Task<MatrixHarness> StartAsync(Action<IServiceCollection> configure)
        => MatrixHarness.CreateAsync(
            new MatrixCell(MatrixChannel.InMemory, MatrixTransport.InMemory, MatrixStore.InMemory), new MatrixBackends(), configure);

    private sealed class DisposalProbe : IDisposable
    {
        public bool Disposed { get; private set; }

        public void Dispose() => Disposed = true;
    }

    private sealed class ThrowsWhenStopped(DisposalProbe probe) : IHostedService
    {
        public Task StartAsync(CancellationToken cancellationToken) => Task.CompletedTask;

        public Task StopAsync(CancellationToken cancellationToken)
            => throw new InvalidOperationException($"the stop went wrong (already disposed: {probe.Disposed})");
    }

    private sealed class FailsWhileDraining : BackgroundService
    {
        protected override async Task ExecuteAsync(CancellationToken stoppingToken)
        {
            await Task.Delay(Timeout.InfiniteTimeSpan, stoppingToken).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
            throw new InvalidOperationException("the drain went wrong");
        }
    }

    private sealed class ThrowsWhenDisposed : IDisposable
    {
        public void Dispose() => throw new InvalidOperationException("the disposal went wrong");
    }

    private sealed class DrainsForever : BackgroundService
    {
        private readonly TaskCompletionSource _running = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public Task Running => _running.Task;

        protected override Task ExecuteAsync(CancellationToken stoppingToken)
        {
            _running.TrySetResult();
            return Task.Delay(Timeout.InfiniteTimeSpan, CancellationToken.None);
        }
    }

    private sealed class NeverStops : IHostedService
    {
        public Task StartAsync(CancellationToken cancellationToken) => Task.CompletedTask;

        public Task StopAsync(CancellationToken cancellationToken) => Task.Delay(Timeout.InfiniteTimeSpan, CancellationToken.None);
    }

    private sealed class LogsTwice(ILogger<LogsTwice> logger) : IHostedService
    {
        public Task StartAsync(CancellationToken cancellationToken)
        {
            logger.LogWarning("the broker is not answering");
            logger.LogWarning("the broker is not answering");
            return Task.CompletedTask;
        }

        public Task StopAsync(CancellationToken cancellationToken) => Task.CompletedTask;
    }
}

/// <summary>
/// That a recorded clean-up failure really turns a test red, and does not hide the test's own failure, is
/// up to the test framework and can only be seen from outside. So the fact starts this test assembly again
/// with a filter for itself, once for each way its body can end, and there plays the test that is reported.
/// </summary>
[Collection(nameof(Round68ColdStartTests))] // alone in the run, as the other test that starts a test host
public sealed class Round69CleanupFailureReportTests
{
    /// <summary>Set for the second process only: whether the body of the test passes there.</summary>
    private const string BodyPassesVariable = "ASYNCRESPONSE_TESTS_CLEANUP_FAILURE_BODY_PASSES";

    private const string LeftBehind = "left behind by the clean-up";
    private const string OwnFailure = "the test's own failure";

    // Only a hang guard: a second test host starts and discovers here, on a loaded CI machine.
    private static readonly TimeSpan HangGuard = TimeSpan.FromMinutes(3);

    [Fact]
    public async Task ACleanupFailure_FailsAPassingTest_AndIsAddedToTheFailureOfAFailingOne()
    {
        if (Environment.GetEnvironmentVariable(BodyPassesVariable) is { Length: > 0 } bodyPasses)
        {
            CleanupFailures.Add(LeftBehind);
            Assert.True(bool.Parse(bodyPasses), OwnFailure);
            return;
        }

        var passing = await ReportOfAFailedRunAsync(bodyPasses: true);
        Assert.Contains(LeftBehind, passing, StringComparison.Ordinal);
        Assert.DoesNotContain(OwnFailure, passing, StringComparison.Ordinal);

        var failing = await ReportOfAFailedRunAsync(bodyPasses: false);
        Assert.Contains(LeftBehind, failing, StringComparison.Ordinal);
        Assert.Contains(OwnFailure, failing, StringComparison.Ordinal);
    }

    private static async Task<string> ReportOfAFailedRunAsync(bool bodyPasses)
    {
        var testAssembly = typeof(Round69CleanupFailureReportTests).Assembly.Location;
        var startInfo = new ProcessStartInfo
        {
            // The muxer that launched this run when it says so, PATH otherwise.
            FileName = Environment.GetEnvironmentVariable("DOTNET_HOST_PATH") is { Length: > 0 } host && File.Exists(host) ? host : "dotnet",
            WorkingDirectory = Path.GetDirectoryName(testAssembly)!,
            RedirectStandardOutput = true,
            RedirectStandardError = true,
            UseShellExecute = false,
            CreateNoWindow = true,
        };
        startInfo.ArgumentList.Add(testAssembly);
        startInfo.ArgumentList.Add("--filter-method");
        startInfo.ArgumentList.Add($"{typeof(Round69CleanupFailureReportTests).FullName}.{nameof(ACleanupFailure_FailsAPassingTest_AndIsAddedToTheFailureOfAFailingOne)}");
        startInfo.Environment[BodyPassesVariable] = bodyPasses.ToString();

        using var process = Process.Start(startInfo)!;

        // Read while it runs: a full pipe would block the process.
        var output = process.StandardOutput.ReadToEndAsync();
        var errors = process.StandardError.ReadToEndAsync();
        using var hangGuard = new CancellationTokenSource(HangGuard);
        try
        {
            await process.WaitForExitAsync(hangGuard.Token);
        }
        catch (OperationCanceledException)
        {
            process.Kill(entireProcessTree: true);
            Assert.Fail($"The second test host was still running after {HangGuard} and was killed.{Environment.NewLine}{await output}{await errors}");
        }

        // 2 says that a test ran and failed. A host that crashed or found no test ends with another code.
        var report = await output + await errors;
        Assert.True(process.ExitCode == 2, $"The test was not reported as failed (exit code {process.ExitCode}, body passes: {bodyPasses}).{Environment.NewLine}{report}");
        return report;
    }
}
