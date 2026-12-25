using System.Collections.Concurrent;
using System.Diagnostics;
using System.Text.Json;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Moq;
using Xunit;
using RecordingTransport = AsyncResponse.Tests.DurableFlowContextTestSupport.RecordingTransport;
using Script = AsyncResponse.Tests.Round70FlowEngineTests.Script;
using ScriptedFlow = AsyncResponse.Tests.Round70FlowEngineTests.ScriptedFlow;

namespace AsyncResponse.Tests;

/// <summary>
/// What a worker job leaves behind for an operator: log lines that say which job or run has failed, in text that whoever
/// wrote the message cannot forge, and a trace that leads back to whoever enqueued it.
/// </summary>
public sealed class Round71JobTrailTests
{
    private const string FlowId = "order-4711";

    // ------------------------------------------------------------------------------- which job has failed

    [Fact]
    public async Task AFailedJob_IsNamedInTheLog_AsAWarning()
    {
        var log = new Log();
        await using var provider = Build(log);

        var failure = await Assert.ThrowsAsync<HttpRequestException>(
            () => HandleAsync(provider, Job(typeof(IInvoices).FullName!, nameof(IInvoices.SendAsync), "invoice-4711")));

        var line = Assert.Single(log.Loud);
        Assert.Contains($"{typeof(IInvoices).FullName}.{nameof(IInvoices.SendAsync)}", line.Message, StringComparison.Ordinal);
        Assert.Contains("invoice-4711", line.Message, StringComparison.Ordinal);
        Assert.Same(failure, line.Error);

        // Whether that was the last attempt is for the transport to know, and its line about that is an Error.
        Assert.Equal(LogLevel.Warning, line.Level);
    }

    /// <summary>Whoever can write to the worker stream chooses these names.</summary>
    [Fact]
    public async Task TheNamesOfAFailedJob_AreCutAndEscaped()
    {
        var log = new Log();
        await using var provider = Build(log);
        var job = Job("No.Such.IService\r\n[Error] forged", "Run\u202E" + new string('m', 100_000), "invoice-4711");

        await Assert.ThrowsAnyAsync<Exception>(() => HandleAsync(provider, job));

        var line = Assert.Single(log.Loud, line => line.Category == typeof(AsyncResponseIngress).FullName);
        Assert.Contains("No.Such.IService", line.Message, StringComparison.Ordinal);
        Assert.Contains("invoice-4711", line.Message, StringComparison.Ordinal);
        AssertNothingForged(log);
        Assert.True(line.Message.Length < 5_000, $"the line has {line.Message.Length} characters");
    }

    /// <summary>
    /// The run, the step and the attempt stand in one line together with the exception. The ingress adds which job it was, and
    /// not the same stack trace once more.
    /// </summary>
    [Fact]
    public async Task AFailedAttemptOfARun_IsLoggedOnce_WithItsStepAndItsNumber()
    {
        var log = new Log();
        var transport = new RecordingTransport();
        await using var provider = Build(log, transport, new Script
        {
            Body = async flow =>
            {
                await flow.StepAsync("reserve", () => Task.CompletedTask);
                await flow.StepAsync("charge", () => throw new HttpRequestException("Connection refused (payments:443)"));
            }
        });
        var job = await StartFlowAsync(provider, transport);

        var first = await Assert.ThrowsAsync<HttpRequestException>(() => HandleAsync(provider, job));
        var second = await Assert.ThrowsAsync<HttpRequestException>(() => HandleAsync(provider, job));

        var ofTheRun = log.Loud.Where(line => line.Error is not null).ToArray();
        Assert.All(log.Loud, line => Assert.Contains(FlowId, line.Message, StringComparison.Ordinal));
        Assert.Equal<Exception>([first, second], ofTheRun.Select(line => line.Error!));
        Assert.All(ofTheRun, line => Assert.Contains("'charge'", line.Message, StringComparison.Ordinal));
        Assert.StartsWith("Attempt 1 ", ofTheRun[0].Message, StringComparison.Ordinal);
        Assert.StartsWith("Attempt 2 ", ofTheRun[1].Message, StringComparison.Ordinal);
        Assert.Equal(2, log.Loud.Count(line => line.Category == typeof(AsyncResponseIngress).FullName));
        Assert.All(log.Loud, line => Assert.Equal(LogLevel.Warning, line.Level));
    }

    public static TheoryData<string, string?> PlacesToFailIn => new()
    {
        { "before the first step", null },
        { "in a step", "charge" },
        { "in a step inside a step", "charge" },
        { "with what a step threw, wrapped", "charge" },
        { "after a step whose failure was caught and one that worked", null }
    };

    /// <summary>A step is only named where the run has failed in it or over it.</summary>
    [Theory]
    [MemberData(nameof(PlacesToFailIn))]
    public async Task TheLineOfAFailedAttempt_NamesNoStepThatHasNothingToDoWithIt(string place, string? expected)
    {
        var log = new Log();
        var transport = new RecordingTransport();
        await using var provider = Build(log, transport, new Script { Body = flow => FailAsync(flow, place) });

        await Assert.ThrowsAnyAsync<Exception>(async () => await HandleAsync(provider, await StartFlowAsync(provider, transport)));

        var line = Assert.Single(log.Loud, line => line.Error is not null);
        Assert.Contains(FlowId, line.Message, StringComparison.Ordinal);
        if (expected is not null)
            Assert.Contains($"'{expected}'", line.Message, StringComparison.Ordinal);
        else
            Assert.DoesNotContain('\'', line.Message);
    }

    private static async Task FailAsync(IDurableFlowContext flow, string place)
    {
        switch (place)
        {
            case "in a step":
                await flow.StepAsync("charge", () => throw new IOException("away"));
                break;
            case "in a step inside a step":
                await flow.StepAsync("charge", () => flow.StepAsync("look-up", () => throw new IOException("away")));
                break;
            case "with what a step threw, wrapped":
                try
                {
                    await flow.StepAsync("charge", () => throw new IOException("away"));
                }
                catch (IOException ex)
                {
                    throw new InvalidOperationException("the order cannot be paid", ex);
                }

                break;
            case "after a step whose failure was caught and one that worked":
                try
                {
                    await flow.StepAsync("notify", () => throw new IOException("away"));
                }
                catch (IOException)
                {
                }

                await flow.StepAsync("charge", () => Task.CompletedTask);
                throw new InvalidOperationException("the flow's own code");
            default:
                throw new InvalidOperationException("the flow's own code");
        }
    }

    /// <summary>Such a failure comes before the run is known, so the job itself has to say which run it was for.</summary>
    [Fact]
    public async Task AWakeUpThatFailsBeforeItsRunIsLoaded_NamesTheRun_AndKeepsTheStack()
    {
        var log = new Log();
        var store = new Mock<IFlowStateStore> { DefaultValue = DefaultValue.Mock };
        var refused = new InvalidOperationException("the store knows no such table");
        store.Setup(s => s.TryAcquireLeaseAsync(It.IsAny<string>(), It.IsAny<string>(), It.IsAny<TimeSpan>(), It.IsAny<CancellationToken>())).ThrowsAsync(refused);
        await using var provider = Build(log, configure: services => services.AddSingleton(store.Object));

        await Assert.ThrowsAsync<InvalidOperationException>(
            () => HandleAsync(provider, Job(typeof(IDurableFlowExecutor).FullName!, nameof(IDurableFlowExecutor.ExecuteAsync), correlationId: null, FlowId)));

        var line = Assert.Single(log.Loud);
        Assert.Contains(FlowId, line.Message, StringComparison.Ordinal);
        Assert.Same(refused, line.Error);
    }

    /// <summary>What is no failure of the run leaves no such line: the flow ends it itself, or parks.</summary>
    [Fact]
    public async Task ARunThatIsFailedByItsFlow_HasOnlyItsOwnLine()
    {
        var log = new Log();
        var transport = new RecordingTransport();
        await using var provider = Build(log, transport, new Script
        {
            Body = flow => flow.StepAsync("charge", () => throw new DurableFlowFailedException("the card is refused"))
        });

        await HandleAsync(provider, await StartFlowAsync(provider, transport));

        var line = Assert.Single(log.Loud);
        Assert.Contains("failed terminally", line.Message, StringComparison.Ordinal);
    }

    /// <summary>Such a job is acknowledged without having run. This line is all that is left of it.</summary>
    [Fact]
    public async Task AJobThatIsDropped_IsNamedInTheLog()
    {
        var log = new Log();
        await using var provider = Build(log);

        await HandleAsync(provider, Job(typeof(IInvoices).FullName!, nameof(IInvoices.SendAsync), " invoice-4711 "));

        var line = Assert.Single(log.Loud);
        Assert.Equal(LogLevel.Error, line.Level);
        Assert.Contains($"{typeof(IInvoices).FullName}.{nameof(IInvoices.SendAsync)}", line.Message, StringComparison.Ordinal);
    }

    /// <summary>A waiter does not get its answer, or gets a failure in its place. The line has to say which one.</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AResponseThatCannotBeDelivered_IsNamedInTheLog(bool norTheFailure)
    {
        var log = new Log();
        await using var provider = Build(log);
        var publisher = new Mock<IAsyncResponsePublisher>();
        if (norTheFailure)
            publisher.Setup(p => p.SetException(It.IsAny<Exception>(), It.IsAny<string>(), It.IsAny<CancellationToken>())).ThrowsAsync(new IOException("the channel is away"));
        var ingress = new AsyncResponseIngress(
            provider.GetRequiredService<IRawAsyncResponsePublisher>(),
            publisher.Object,
            provider.GetRequiredService<WorkerJobExecutor>(),
            provider.GetRequiredService<AsyncResponseContextPropagation>(),
            provider.GetRequiredService<ILogger<AsyncResponseIngress>>());

        var outcome = await Record.ExceptionAsync(() => ingress.HandleResponseMessageAsync("<html>", "answer-4711"));

        Assert.Equal(norTheFailure, outcome is IOException);
        var lines = log.Loud.Where(line => line.Category == typeof(AsyncResponseIngress).FullName).ToArray();
        Assert.Equal(norTheFailure ? 2 : 1, lines.Length);
        Assert.All(lines, line => Assert.Contains("answer-4711", line.Message, StringComparison.Ordinal));
    }

    // ------------------------------------------------------------------------------- text that cannot be forged

    public static TheoryData<string> SpellingsWithALineBreak => new()
    {
        "\r\n" + typeof(IPing).FullName,
        "\u2028" + typeof(IPing).FullName,
        $"{typeof(IPing).FullName},\r\n{typeof(IPing).Assembly.GetName().Name}",
        $"{typeof(IPing).FullName}, {typeof(IPing).Assembly.GetName().Name}\r\n"
    };

    /// <summary>The runtime reads past white space in a type's name, so a job can run under a name with a line break in it.</summary>
    [Theory]
    [MemberData(nameof(SpellingsWithALineBreak))]
    public async Task TheLinesOfAJobThatRan_HoldNoLineBreakOfItsWriter(string service)
    {
        var log = new Log();
        await using var provider = Build(log);

        try
        {
            await HandleAsync(provider, Job(service, nameof(IPing.PingAsync), "ping-4711"));
        }
        catch (InvalidOperationException)
        {
            // A runtime that does not read past it refuses the job, and says so in the same log.
        }

        AssertNothingForged(log);
    }

    /// <summary>Line and paragraph separators, and the controls of the writing direction. No viewer shows them.</summary>
    private static readonly char[] InvisibleControls =
        ['\u2028', '\u2029', '\u061C', '\u200E', '\u200F', '\u202A', '\u202B', '\u202C', '\u202D', '\u202E', '\u2066', '\u2067', '\u2068', '\u2069'];

    /// <summary>
    /// The other invisible characters stay: composed emoji are made with one (U+200D), and some scripts need them. A flow id
    /// has four characters more that it must not hold.
    /// </summary>
    [Fact]
    public void AnId_IsRefusedForExactlyTheseControls()
    {
        for (var unit = char.MinValue; unit < char.MaxValue; unit++)
        {
            if (char.IsSurrogate(unit) || unit is '/' or '\\' or '?' or '#')
                continue;

            var id = $"order{unit}4711";
            var refused = char.IsControl(unit) || InvisibleControls.Contains(unit);
            Assert.True(refused == (AsyncResponseChannelOptions.CorrelationIdNotPortable(id) is not null), $"correlation id with U+{(int)unit:X4}");
            Assert.True(refused == (FlowStateConcurrency.FlowIdNotPortable(id) is not null), $"flow id with U+{(int)unit:X4}");
        }
    }

    [Fact]
    public async Task AnIdWithSuchAControl_IsRefusedWhereItEnters()
    {
        var log = new Log();
        var transport = new RecordingTransport();
        await using var provider = Build(log, transport);
        foreach (var unit in InvisibleControls)
        {
            var id = $"order{unit}4711";
            var code = $"\\u{(int)unit:x4}";

            var refusals = new[]
            {
                Assert.Throws<ArgumentException>(() => provider.GetRequiredService<IAsyncResponseBuilder>().For<OperationResult>(id)),
                await Assert.ThrowsAsync<ArgumentException>(() => provider.GetRequiredService<IAsyncResponsePublisher>().SetResponse(new OperationResult(), id)),
                await Assert.ThrowsAsync<ArgumentException>(() => provider.GetRequiredService<IDurableFlows>().StartAsync<ScriptedFlow, string>("input", id))
            };

            // The text says which character it is, since nobody can see it, and does not hold it itself.
            Assert.All(refusals, refusal => Assert.Contains($"order{code}4711", refusal.Message, StringComparison.Ordinal));
            Assert.All(refusals, refusal => Assert.DoesNotContain(refusal.Message, IsForged));
        }

        Assert.Empty(transport.Jobs);
        AssertNothingForged(log);
    }

    /// <summary>It cannot be thrown back at whoever sent it, so the ingress acknowledges the message and says so.</summary>
    [Fact]
    public async Task AMessageWithSuchAnId_EndsLikeOneWithAControlCharacter()
    {
        var expected = await LeftByAsync('\a');
        Assert.Equal(2, expected.Length);

        foreach (var unit in InvisibleControls)
            Assert.Equal(expected, await LeftByAsync(unit));

        static async Task<string[]> LeftByAsync(char unit)
        {
            var log = new Log();
            await using var provider = Build(log);
            var id = $"order{unit}4711";

            await provider.GetRequiredService<IAsyncResponseIngress>().HandleResponseMessageAsync("{}", id);
            await HandleAsync(provider, Job(typeof(IInvoices).FullName!, nameof(IInvoices.SendAsync), id));

            AssertNothingForged(log);
            return [.. log.Loud.Select(line => $"{line.Level} {line.Category}: {line.Message.Replace($"\\u{(int)unit:x4}", "[unit]", StringComparison.Ordinal)}")];
        }
    }

    private static void AssertNothingForged(Log log)
        => Assert.All(log.Lines, line => Assert.False(
            line.Message.Any(IsForged) || (line.Error?.Message.Any(IsForged) ?? false),
            $"{line.Category} wrote a raw control character: {JsonSerializer.Serialize(line.Message)}"));

    private static bool IsForged(char unit)
        => char.IsControl(unit) || InvisibleControls.Contains(unit);

    // ------------------------------------------------------------------------------- who has published it

    private const string PublishersTrace = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01";

    /// <summary>The span of the request ends long before a flow that it has started, so that is no parent for the job's span.</summary>
    [Fact]
    public async Task TheExecutionOfAJob_IsLinkedToTheSpanThatPublishedIt()
    {
        var transport = new RecordingTransport();
        await using var provider = Build(new Log(), transport);
        ActivityTraceId request;
        using (var activity = new Activity("POST /orders") { TraceStateString = "vendor=1" }.SetIdFormat(ActivityIdFormat.W3C).Start())
        {
            request = activity.TraceId;
            await provider.GetRequiredService<IAsyncResponseBuilder>().EnqueueWorkerAsync<IPing>(ping => ping.PingAsync());
        }

        using var collector = new AsyncResponseActivityCollector();
        await HandleAsync(provider, AsyncResponseJson.Serialize(Assert.Single(transport.Jobs)));

        var execution = Assert.Single(collector.All(), span => span.OperationName == "asyncresponse.worker.execute");
        var link = Assert.Single(execution.Links);
        Assert.Equal(request, link.Context.TraceId);
        Assert.Equal("vendor=1", link.Context.TraceState);
        Assert.NotEqual(request, execution.TraceId);
    }

    /// <summary>A wake-up that is put off, or published anew, is still the job that somebody enqueued once.</summary>
    [Fact]
    public void ACopyOfAJob_KeepsTheLinkToItsFirstPublisher()
    {
        var job = JsonSafety.SafeDeserialize<WorkerJobEnvelope>(Job(typeof(IPing).FullName!, nameof(IPing.PingAsync), "ping-1", publisher: PublishersTrace))!;

        Assert.Contains(PublishersTrace, AsyncResponseJson.Serialize(DurableFlowExecutor.CopyOf(job)), StringComparison.Ordinal);
        Assert.Contains(PublishersTrace, AsyncResponseJson.Serialize(DurableFlowExecutor.CopyForRedelay(job, DateTime.UtcNow)), StringComparison.Ordinal);
    }

    /// <summary>
    /// Both serializers write the same, as queued jobs are read across deployments. And a job that nobody's span has published
    /// looks as it would to a build that does not know these members.
    /// </summary>
    [Fact]
    public void ThePublisher_IsWrittenAlikeByBothSerializers_AndNotAtAllWithoutOne()
    {
        var linked = JsonSerializer.Deserialize<WorkerJobEnvelope>(Job(typeof(IPing).FullName!, nameof(IPing.PingAsync), "ping-3", publisher: PublishersTrace, publisherState: "vendor=1"))!;
        var plain = JsonSerializer.Deserialize<WorkerJobEnvelope>(Job(typeof(IPing).FullName!, nameof(IPing.PingAsync), "ping-3"))!;

        var json = AsyncResponseJson.Serialize(linked);
        Assert.Contains(PublishersTrace, json, StringComparison.Ordinal);
        Assert.Contains("vendor=1", json, StringComparison.Ordinal);
        Assert.Equal(JsonSerializer.Serialize(linked), json);
        Assert.DoesNotContain("trace", AsyncResponseJson.Serialize(plain), StringComparison.OrdinalIgnoreCase);
        Assert.Equal(JsonSerializer.Serialize(plain), AsyncResponseJson.Serialize(plain));

        // The producer compares its estimate with the size limit of the ingress, so that must never fall short.
        Assert.True(AsyncResponseBuilderBase.TryEstimateUpperBound(linked, out var withPublisher));
        Assert.True(AsyncResponseBuilderBase.TryEstimateUpperBound(plain, out var without));
        Assert.True(withPublisher - without >= json.Length - AsyncResponseJson.Serialize(plain).Length);
    }

    public static TheoryData<string?, string?> LinksThatSayNothing => new()
    {
        { null, null },
        { "", "vendor=1" },
        { "not a trace", null },
        { "00-00000000000000000000000000000000-0000000000000000-01", null },
        { new string('a', 100_000), null }
    };

    /// <summary>The members come off the worker stream. Whatever they hold, the job runs, and nothing of it ends up in the trace.</summary>
    [Theory]
    [MemberData(nameof(LinksThatSayNothing))]
    public async Task AJobWithoutAUsablePublisher_RunsWithoutALink(string? publisher, string? state)
    {
        await using var provider = Build(new Log());
        using var collector = new AsyncResponseActivityCollector();

        await HandleAsync(provider, Job(typeof(IPing).FullName!, nameof(IPing.PingAsync), "ping-2", publisher: publisher, publisherState: state));

        Assert.Empty(Assert.Single(collector.All(), span => span.OperationName == "asyncresponse.worker.execute").Links);
    }

    /// <summary>Only ids that every reader understands travel, and a vendor's part that is too long is left behind alone.</summary>
    [Fact]
    public void APublisher_IsNotedOnlyWithIdsThatOthersCanRead()
    {
        static WorkerJobEnvelope Stamped()
        {
            var job = new WorkerJobEnvelope { Call = new ReflectionCallDto { ServiceInterfaceFullName = "S", MethodName = "M", Params = [] } };
            AsyncResponseDiagnostics.StampPublisher(job);
            return job;
        }

        Activity.Current = null;
        Assert.Null(Stamped().TraceParent);
        using (new Activity("old").SetIdFormat(ActivityIdFormat.Hierarchical).Start())
            Assert.Null(Stamped().TraceParent);
        foreach (var (state, travels) in new[] { ("vendor=1", true), ("vendor=" + new string('1', 506), false), ("vendor=\r\nforged", false) })
        {
            using var request = new Activity("new") { TraceStateString = state }.SetIdFormat(ActivityIdFormat.W3C).Start();
            var job = Stamped();
            Assert.Equal(request.Id, job.TraceParent);
            Assert.Equal(travels ? state : null, job.TraceState);
        }
    }

    /// <summary>The propagator of docs/observability.md: the job then lies in the trace of the request itself, and needs no link.</summary>
    [Fact]
    public async Task APropagatorCanPutAJobIntoTheTraceOfItsRequest()
    {
        var transport = new RecordingTransport();
        await using var provider = Build(new Log(), transport, configure: services => services.AddSingleton<IAsyncResponseContextPropagator, TracePropagator>());
        var ended = new ConcurrentQueue<Activity>();
        using var listener = new ActivityListener
        {
            ShouldListenTo = source => source.Name is "MyApp.Jobs" or AsyncResponseDiagnostics.ActivitySourceName,
            Sample = (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllDataAndRecorded,
            SampleUsingParentId = (ref ActivityCreationOptions<string> _) => ActivitySamplingResult.AllDataAndRecorded,
            ActivityStopped = ended.Enqueue
        };
        ActivitySource.AddActivityListener(listener);
        ActivityTraceId request;
        using (var activity = new Activity("POST /orders").SetIdFormat(ActivityIdFormat.W3C).Start())
        {
            request = activity.TraceId;
            await provider.GetRequiredService<IAsyncResponseBuilder>().EnqueueWorkerAsync<IPing>(ping => ping.PingAsync());
        }

        await HandleAsync(provider, AsyncResponseJson.Serialize(Assert.Single(transport.Jobs)));

        var execution = Assert.Single(ended, span => span.TraceId == request && span.OperationName == "asyncresponse.worker.execute");
        Assert.Empty(execution.Links);
        Assert.Equal(Assert.Single(ended, span => span.TraceId == request && span.OperationName == "continued").SpanId, execution.ParentSpanId);
    }

    public sealed class TracePropagator : IAsyncResponseContextPropagator
    {
        private static readonly ActivitySource Source = new("MyApp.Jobs"); // tracing.AddSource("MyApp.Jobs")

        public void Capture(IDictionary<string, string> carrier)
        {
            if (Activity.Current is { IdFormat: ActivityIdFormat.W3C, Id: { } id })
                carrier["traceparent"] = id;
        }

        public IDisposable Restore(IReadOnlyDictionary<string, string> carrier)
        {
            carrier.TryGetValue("traceparent", out var request);
            return (IDisposable?)Source.StartActivity("continued", ActivityKind.Consumer, request) ?? Nothing.Instance;
        }

        private sealed class Nothing : IDisposable
        {
            public static readonly Nothing Instance = new();
            public void Dispose() { }
        }
    }

    // ------------------------------------------------------------------------------- support

    public interface IInvoices
    {
        Task SendAsync(string number);
    }

    private sealed class Invoices : IInvoices
    {
        public Task SendAsync(string number) => throw new HttpRequestException("Connection refused (mail:25)");
    }

    public interface IPing
    {
        Task PingAsync();
    }

    private sealed class Ping : IPing
    {
        public Task PingAsync() => Task.CompletedTask;
    }

    /// <summary>Everything that is logged, with its level and where it comes from.</summary>
    internal sealed class Log : ILoggerProvider
    {
        public ConcurrentQueue<(LogLevel Level, string Category, string Message, Exception? Error)> Lines { get; } = new();

        /// <summary>What an operator sees who looks at warnings and errors.</summary>
        public IReadOnlyList<(LogLevel Level, string Category, string Message, Exception? Error)> Loud => [.. Lines.Where(line => line.Level >= LogLevel.Warning)];

        public ILogger CreateLogger(string categoryName) => new Sink(this, categoryName);

        public void Dispose()
        {
        }

        private sealed class Sink(Log owner, string category) : ILogger
        {
            public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

            public bool IsEnabled(LogLevel logLevel) => true;

            public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
                => owner.Lines.Enqueue((logLevel, category, formatter(state, exception), exception));
        }
    }

    private static ServiceProvider Build(Log log, IWorkerTransport? transport = null, Script? script = null, Action<IServiceCollection>? configure = null)
    {
        var services = new ServiceCollection();
        services.AddLogging(logging => logging.ClearProviders().SetMinimumLevel(LogLevel.Trace).AddProvider(log));
        services.AddSingleton<IInvoices, Invoices>().AddSingleton<IPing, Ping>();
        services.AddSingleton(script ?? new Script { Body = _ => Task.CompletedTask });
        services.AddAsyncResponse().WithInMemoryChannel().WithInMemoryDurableFlows().WithDurableFlow<ScriptedFlow, string>();
        services.AddSingleton(transport ?? new RecordingTransport());
        configure?.Invoke(services);
        return services.BuildServiceProvider();
    }

    private static Task HandleAsync(ServiceProvider provider, string job)
        => provider.GetRequiredService<IAsyncResponseIngress>().HandleWorkerMessageAsync(job);

    /// <summary>Starts the flow, and returns its first job as a broker would hand it out.</summary>
    private static async Task<string> StartFlowAsync(ServiceProvider provider, RecordingTransport transport)
    {
        await provider.GetRequiredService<IDurableFlows>().StartAsync<ScriptedFlow, string>("input", FlowId);
        return AsyncResponseJson.Serialize(Assert.Single(transport.Jobs));
    }

    /// <summary>A job as somebody else might write it to the worker stream.</summary>
    private static string Job(string service, string method, string? correlationId, string? argument = null, string? publisher = null, string? publisherState = null)
        => JsonSerializer.Serialize(new Dictionary<string, object?>
        {
            ["SchemaVersion"] = WorkerJobEnvelopeSchema.Current,
            ["Call"] = new Dictionary<string, object?>
            {
                ["ServiceInterfaceFullName"] = service,
                ["MethodName"] = method,
                ["Params"] = argument is null && method != nameof(IInvoices.SendAsync) ? Array.Empty<object>() : [new Dictionary<string, object?> { ["Value"] = argument ?? "4711" }]
            },
            ["CorrelationId"] = correlationId,
            ["TraceParent"] = publisher,
            ["TraceState"] = publisherState
        });
}
