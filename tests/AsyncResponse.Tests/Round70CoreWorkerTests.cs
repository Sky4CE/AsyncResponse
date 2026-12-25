using System.Collections.Concurrent;
using System.Diagnostics;
using System.Diagnostics.Metrics;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Xunit;

namespace AsyncResponse.Tests;

/// <summary>
/// A worker job at the ingress: what counts as its failure, and what the operator is told when this build does not have
/// what the job calls.
/// </summary>
public sealed class Round70CoreWorkerTests
{
    private const string FlowId = "round70-flow";

    public interface IWakeUp
    {
        Task RunAsync(bool heldByOwnJob);
    }

    /// <summary>Never registered, as on a host that does not run it.</summary>
    public interface INobodyRunsThis
    {
        Task RunAsync(bool heldByOwnJob);
    }

    /// <summary>Stands for the flow engine, which finds the lease of the flow held.</summary>
    private sealed class WakeUp : IWakeUp
    {
        public Task RunAsync(bool heldByOwnJob)
            => throw new DurableFlowLeaseContendedException(FlowId, "the lease is held") { IsHeldByOwnJob = heldByOwnJob };
    }

    /// <summary>Keeps what is logged from <see cref="LogLevel.Information"/> up apart from the rest.</summary>
    private sealed class LeveledLog : ILoggerProvider, ILogger
    {
        public ConcurrentQueue<(LogLevel Level, string Message)> Entries { get; } = new();

        public ILogger CreateLogger(string categoryName) => this;

        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
            => Entries.Enqueue((logLevel, formatter(state, exception)));

        public void Dispose()
        {
        }
    }

    private static ServiceProvider Build(LeveledLog? log = null)
    {
        var services = new ServiceCollection();
        services.AddLogging(logging =>
        {
            logging.ClearProviders().SetMinimumLevel(LogLevel.Trace);
            if (log is not null)
                logging.AddProvider(log);
        });
        services.AddSingleton<IWakeUp, WakeUp>();
        services.AddAsyncResponse().WithInMemoryChannel();
        return services.BuildServiceProvider();
    }

    private static string Job(string service, string method, bool argument = true)
        => $$$"""{"SchemaVersion":1,"Call":{"ServiceInterfaceFullName":"{{{service}}}","MethodName":"{{{method}}}","Params":[{"Value":{{{(argument ? "true" : "false")}}}}]}}""";

    /// <summary>
    /// The second delivery of a wake-up whose flow is still running on this very job: it has come too early, and the
    /// transport keeps it. Where a flow waits for days that happens every few minutes, so nobody may be alerted by it.
    /// </summary>
    [Fact]
    public async Task AWakeUpWhoseFlowIsStillRunningOnIt_IsNoFailure()
    {
        var log = new LeveledLog();
        await using var provider = Build(log);
        using var outcomes = new Round70WorkerOutcomes();
        using var spans = new Round70Spans();

        // Still thrown: the transport has to know that the job is not done.
        var early = await Assert.ThrowsAsync<DurableFlowLeaseContendedException>(() => provider.GetRequiredService<IAsyncResponseIngress>()
            .HandleWorkerMessageAsync(Job(typeof(IWakeUp).FullName!, nameof(IWakeUp.RunAsync))));

        Assert.True(early.IsHeldByOwnJob);
        Assert.Empty(outcomes.Seen);
        Assert.Contains(spans.Ended, span => span.OperationName == "asyncresponse.worker.execute");
        Assert.DoesNotContain(spans.Ended, span => span.Status is ActivityStatusCode.Error);
        Assert.DoesNotContain(log.Entries, entry => entry.Level > LogLevel.Debug);
        Assert.Contains(log.Entries, entry => entry.Message.Contains(FlowId, StringComparison.Ordinal));
    }

    /// <summary>A lease that nobody can be shown to hold may stay held for good. That one has to count.</summary>
    [Fact]
    public async Task AWakeUpThatCannotGetItsLease_FailsLikeAnyJob()
    {
        var log = new LeveledLog();
        await using var provider = Build(log);
        using var outcomes = new Round70WorkerOutcomes();
        using var spans = new Round70Spans();

        await Assert.ThrowsAsync<DurableFlowLeaseContendedException>(() => provider.GetRequiredService<IAsyncResponseIngress>()
            .HandleWorkerMessageAsync(Job(typeof(IWakeUp).FullName!, nameof(IWakeUp.RunAsync), argument: false)));

        Assert.Equal(["failed"], outcomes.Seen);
        Assert.Contains(log.Entries, entry => entry.Level is LogLevel.Warning && entry.Message.Contains(nameof(IWakeUp.RunAsync), StringComparison.Ordinal));
        Assert.Equal(
            ["asyncresponse.ingress.worker", "asyncresponse.worker.execute"],
            spans.Ended.Where(span => span.Status is ActivityStatusCode.Error).Select(span => span.OperationName).Order());
    }

    /// <summary>
    /// In the middle of a deploy the likely reason is that a newer version has the class, the registration or the method,
    /// and enqueues for it already. Nothing else in the message would tell.
    /// </summary>
    [Theory]
    [InlineData("AsyncResponse.Tests.IOnlyTheNextVersionHasThis", nameof(IWakeUp.RunAsync), "not found in loaded assemblies")]
    [InlineData("AsyncResponse.Tests.Round70CoreWorkerTests+INobodyRunsThis", nameof(IWakeUp.RunAsync), "is not registered")]
    [InlineData("AsyncResponse.Tests.Round70CoreWorkerTests+IWakeUp", "RunWithCareAsync", "No method")]
    public async Task ACallThatThisBuildDoesNotHave_NamesTheDeployAsAReason(string service, string method, string reason)
    {
        await using var provider = Build();

        var refusal = await Assert.ThrowsAnyAsync<InvalidOperationException>(() => provider.GetRequiredService<IAsyncResponseIngress>()
            .HandleWorkerMessageAsync(Job(service, method)));

        Assert.Contains(reason, refusal.Message, StringComparison.Ordinal);
        Assert.Contains("newer version of the application", refusal.Message, StringComparison.Ordinal);
    }
}

/// <summary>The outcomes the worker-job counter got from the flow of the test that made this.</summary>
internal sealed class Round70WorkerOutcomes : IDisposable
{
    private readonly AsyncLocal<bool> _thisFlow = new() { Value = true };
    private readonly ConcurrentQueue<object?> _seen = new();
    private readonly MeterListener _listener;

    public Round70WorkerOutcomes()
    {
        _listener = new MeterListener
        {
            InstrumentPublished = (instrument, listener) =>
            {
                if (instrument.Meter.Name == AsyncResponseDiagnostics.MeterName && instrument.Name == "asyncresponse.worker.jobs")
                    listener.EnableMeasurementEvents(instrument);
            }
        };
        _listener.SetMeasurementEventCallback<long>((_, _, tags, _) =>
        {
            if (_thisFlow.Value)
                _seen.Enqueue(tags.ToArray().Single(tag => tag.Key == "outcome").Value);
        });
        _listener.Start();
    }

    public IReadOnlyCollection<object?> Seen => _seen;

    public void Dispose() => _listener.Dispose();
}

/// <summary>The library's spans that ended in the trace of the test that made this.</summary>
internal sealed class Round70Spans : IDisposable
{
    private readonly ConcurrentQueue<Activity> _ended = new();
    private readonly ActivityListener _listener;
    private readonly Activity _trace;

    public Round70Spans()
    {
        _trace = new Activity(nameof(Round70Spans)).SetIdFormat(ActivityIdFormat.W3C).Start();
        var trace = _trace.TraceId;
        _listener = new ActivityListener
        {
            ShouldListenTo = static source => source.Name == AsyncResponseDiagnostics.ActivitySourceName,
            Sample = static (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllDataAndRecorded,
            ActivityStopped = span =>
            {
                if (span.TraceId == trace)
                    _ended.Enqueue(span);
            }
        };
        ActivitySource.AddActivityListener(_listener);
    }

    public IReadOnlyCollection<Activity> Ended => _ended;

    public void Dispose()
    {
        _listener.Dispose();
        _trace.Dispose();
    }
}
