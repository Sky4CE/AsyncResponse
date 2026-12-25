using AsyncResponse.Conformance;
using AsyncResponse.Testing;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using System.Text;
using Xunit;

namespace AsyncResponse.Tests;

/// <summary>
/// The machinery that other tests stand on: how the two shared harnesses look for message bodies in what is logged, and how
/// a step of the virtual clock waits for more than one timer. A mistake here makes those tests unable to fail.
/// </summary>
public sealed class Round71TestSuiteTests
{
    private const string Body = $$"""{"Status":2,"Secret":"{{Confidential.Marker}}"}""";

    /// <summary>What a log sink writes of an entry: its text, the values by themselves, the exception with its data, and the scopes around it.</summary>
    public static TheoryData<string> WaysIntoALog => ["text", "bytes", "value", "exception", "exception data", "scope"];

    [Theory]
    [MemberData(nameof(WaysIntoALog))]
    public async Task ABodyInTheLogOfAHost_FailsTheTest(string way)
    {
        var harness = await StartHostAsync(way);

        await harness.DisposeAsync();

        AssertHeldAgainstTheTest(Assert.Single(CleanupFailures.Take()));
    }

    [Theory]
    [MemberData(nameof(WaysIntoALog))]
    public async Task ABodyInTheLogOfAChannel_FailsTheTest(string way)
    {
        var harness = ChannelHarness();
        Log(harness.Provider.GetRequiredService<ILogger<Talks>>(), way);

        await harness.DisposeAsync();

        AssertHeldAgainstTheTest(Assert.Single(CleanupFailures.Take()));
    }

    [Fact]
    public async Task WhatTheLibraryMayLog_FailsNoTest()
    {
        var host = await StartHostAsync("nothing of it");
        var channel = ChannelHarness();
        Log(channel.Provider.GetRequiredService<ILogger<Talks>>(), "nothing of it");

        await host.DisposeAsync();
        await channel.DisposeAsync();

        Assert.Empty(CleanupFailures.Take());
    }

    /// <summary>
    /// The other half: a line that shows the context of a job, or only the names in it, has the marker, since every job of a
    /// host carries it. (That its arguments do is in the contract itself.)
    /// </summary>
    [Fact]
    public async Task EveryContextOfAHost_HasTheMarker_InANameAndInItsValue()
    {
        await using var harness = await StartHostAsync("nothing of it");

        var entry = Assert.Single(harness.Provider.GetRequiredService<AsyncResponseContextPropagation>().Capture()!);

        Assert.Contains(Confidential.Marker, entry.Key, StringComparison.Ordinal);
        Assert.Equal(Confidential.Marker, entry.Value);
    }

    [Fact]
    public async Task AStepOfTheClock_WaitsUntilAsManyWaitsHaveBegunAsEndThen()
    {
        var clock = new VirtualTimeProvider();
        var began = clock.GetUtcNow();
        var due = began.AddSeconds(5);
        var first = Task.Delay(TimeSpan.FromSeconds(5), clock);
        var another = Task.Delay(TimeSpan.FromSeconds(6), clock);

        var step = clock.AdvanceToTimerAsync(due, "the two waits never began", timers: 2);

        // It has looked once by now, and has seen one timer.
        Assert.Equal((1, false, began), (clock.TimersDueAt(due), step.IsCompleted, clock.GetUtcNow()));

        var second = Task.Delay(TimeSpan.FromSeconds(5), clock);
        await step;
        await first;
        await second;
        Assert.Equal((0, 1, due), (clock.TimersDueAt(due), clock.TimersDueAt(due.AddSeconds(1)), clock.GetUtcNow()));
        Assert.False(another.IsCompleted);
    }

    private static Task<MatrixHarness> StartHostAsync(string way)
        => MatrixHarness.CreateAsync(
            new MatrixCell(MatrixChannel.InMemory, MatrixTransport.InMemory, MatrixStore.InMemory),
            new MatrixBackends(),
            services => services.AddHostedService(provider => new Talks(way, provider.GetRequiredService<ILogger<Talks>>())));

    private static ChannelConformanceHarness ChannelHarness()
    {
        var services = new ServiceCollection();
        services.AddSingleton<ConformanceLog>();
        services.AddSingleton(typeof(ILogger<>), typeof(ConformanceLogger<>));
        return new ChannelConformanceHarness(services.BuildServiceProvider());
    }

    private static void AssertHeldAgainstTheTest(string failure)
    {
        Assert.Contains("a message body is in the log", failure, StringComparison.Ordinal);
        Assert.Contains(nameof(Talks), failure, StringComparison.Ordinal); // who has logged it
        Assert.Contains(Confidential.Marker, failure, StringComparison.Ordinal);
    }

    private static void Log(ILogger logger, string way)
    {
        switch (way)
        {
            case "text":
                logger.LogTrace("Publishing {Json}", Body);
                break;
            case "bytes":
                logger.LogDebug("Publishing {Body}", Encoding.UTF8.GetBytes(Body));
                break;
            case "value":
                logger.Log(LogLevel.Information, default, new Dictionary<string, object?> { ["Json"] = Body }, null, static (_, _) => "Publishing");
                break;
            case "exception":
                logger.LogWarning(new IOException("The publish failed.", new FormatException($"Cannot read {Body}")), "Publishing failed");
                break;
            case "exception data":
                logger.LogError(new IOException("The publish failed.", new FormatException("Cannot read it.") { Data = { ["body"] = Body } }), "Publishing failed");
                break;
            case "scope":
                logger.BeginScope("publishing {Json}", Body)?.Dispose();
                break;
            default:
                logger.LogError(new FormatException("Cannot read it."), "Publishing {Length} characters for {CorrelationId} failed", Body.Length, "conformance-1");
                break;
        }
    }

    private sealed class Talks(string way, ILogger logger) : IHostedService
    {
        public Task StartAsync(CancellationToken cancellationToken)
        {
            Log(logger, way);
            return Task.CompletedTask;
        }

        public Task StopAsync(CancellationToken cancellationToken) => Task.CompletedTask;
    }
}
