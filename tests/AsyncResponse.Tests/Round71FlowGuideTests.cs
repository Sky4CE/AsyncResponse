using System.Collections.Concurrent;
using System.Net;
using System.Text.RegularExpressions;
using AsyncResponse.Testing;
using Microsoft.Extensions.DependencyInjection;
using Xunit;
using static AsyncResponse.Tests.DurableFlowContextTestSupport;

namespace AsyncResponse.Tests;

/// <summary>
/// What docs/durable-flows.md recommends for the steps of a flow, run as it stands there: the key a remote system
/// recognises a repeated request by, and the best-effort and compensation patterns, through replays and through the
/// crashes and restarts of the testing kit.
/// </summary>
public sealed class Round71FlowGuideTests
{
    /// <summary>Ends a hang; no test waits for it.</summary>
    private static readonly TimeSpan Guard = TimeSpan.FromSeconds(30);

    // ---------------------------------------------------------------------------------------------
    // The key of a remote side effect.

    /// <summary>
    /// The payment service does the work, and the reply to the call is lost. The step is repeated and sends its request
    /// again, under a new correlation id. The service recognises it by the key the page recommends, and it tells the two
    /// payments of the run apart.
    /// </summary>
    [Fact]
    public async Task TheDocumentedKey_KeepsARemoteOperationSingle_WhenItsStepIsRepeated()
    {
        var payments = new Payments();
        await using var harness = await FlowTestHarness.StartAsync(options =>
        {
            options.RealTimeGuard = Guard;
            options.ConfigureServices = services => services.AddSingleton(payments);
            options.ConfigureAsyncResponse = builder => builder.WithDurableFlow<PayingFlow, ParkInput>();
        });

        var run = await harness.StartFlowAsync<PayingFlow, ParkInput>(new ParkInput(1));
        foreach (var step in new[] { "charge", "tip" })
        {
            await harness.AdvanceAsync(TimeSpan.FromSeconds(10)); // the backoff behind the call whose reply was lost
            await run.WaitForAwaitingStepAsync(step);
            await run.ReplyAsync(new OperationResult { Status = OperationStatus.Completed }, step);
            await run.WaitForStepCompletedAsync(step);
        }

        Assert.Equal(FlowRunStatus.Succeeded, await run.WaitForFinishedAsync());
        Assert.Equal((4, 2), (payments.CorrelationIds.Distinct().Count(), payments.Operations.Count));
        Assert.Equal([$"{run.FlowId}/charge", $"{run.FlowId}/tip"], payments.Operations.Keys.Order(StringComparer.Ordinal));
    }

    /// <summary>Rule 2 of the page and the remarks an editor shows name the key that the test above has tried.</summary>
    [Theory]
    [InlineData("docs/durable-flows.md", 1)]
    [InlineData("src/AsyncResponse.Abstractions/IDurableFlowContext.cs", 2)]
    public void TheRecommendedKey_IsTheOneThatStaysTheSame(string file, int times)
    {
        var text = File.ReadAllText(Path.Combine(Round69FlowStoreDocsTests.FindRepoRoot(), file));

        Assert.True(Regex.Count(text, Regex.Escape(Sample("idempotency key"))) >= times, $"{file} does not give the key");
    }

    /// <summary>
    /// The correlation id is new each time a request is repeated, so it is no key for one. (A recovery callback is
    /// something else: there the same response comes twice, under the same id.)
    /// </summary>
    [Fact]
    public void NoPageAndNoRemark_RecommendsTheCorrelationIdAsTheKeyOfARequest()
    {
        var root = Round69FlowStoreDocsTests.FindRepoRoot();
        var files = Directory.EnumerateFiles(Path.Combine(root, "docs"), "*.md")
            .Append(Path.Combine(root, "README.md"))
            .Concat(new[] { "samples", "src" }.SelectMany(folder => Directory.EnumerateFiles(Path.Combine(root, folder), "*.cs", SearchOption.AllDirectories)))
            .Where(static file => !file.Contains($"{Path.DirectorySeparatorChar}obj{Path.DirectorySeparatorChar}", StringComparison.Ordinal));

        Assert.Equal(
            ["recovery.md"],
            files.Where(static file => Regex.IsMatch(Squeeze(File.ReadAllText(file)), @"side effects?( \S+)? on the correlation id", RegexOptions.IgnoreCase)).Select(Path.GetFileName));
    }

    // ---------------------------------------------------------------------------------------------
    // The documented patterns.

    /// <summary>
    /// The guide's best-effort stage with the rest of a flow behind it. Nobody answers, and the flow goes on. Each timer
    /// and the child flow replay it from the top, and none of them sends the request again or waits for its time-out again.
    /// </summary>
    [Fact]
    public async Task TheDocumentedBestEffortStage_IsTriedOnce_HoweverOftenTheFlowIsReplayed()
    {
        var scheduler = new AcceptingServer();
        using var http = new HttpClient(scheduler);
        await using var harness = await StartPipelineAsync(http, builder => builder.WithDurableFlow<NightlyFlow, ParkInput>().WithDurableFlow<ParkNoopFlow, ParkInput>());
        var start = harness.Clock.GetUtcNow();
        var run = await harness.StartFlowAsync<NightlyFlow, ParkInput>(new ParkInput(1));
        await run.WaitForAwaitingStepAsync("run-lineage");

        // Half an hour for the answer that does not come, and two timers of six hours.
        await harness.AdvanceAsync(start + TimeSpan.FromMinutes(12 * 60 + 31) - harness.Clock.GetUtcNow());

        Assert.True(scheduler.Requests == 1, $"the request went out {scheduler.Requests} times");
        Assert.Equal(FlowRunStatus.Succeeded, await run.WaitForFinishedAsync());
    }

    /// <summary>
    /// A crash injected at the step that a documented pattern guards is a crash for the flow, not a failure of the step:
    /// the pattern's <c>catch</c> does not get past it. The next attempt goes on from the last checkpoint, and each side
    /// effect happens once.
    /// </summary>
    [Theory]
    [InlineData("best effort", true)]
    [InlineData("best effort", false)]
    [InlineData("compensation", true)]
    [InlineData("compensation", false)]
    public async Task AnInjectedCrash_IsNoFailedStepForADocumentedPattern(string pattern, bool before)
    {
        var scheduler = new AcceptingServer();
        using var http = new HttpClient(scheduler);
        var shop = new Round70FlowContextTests.Shop();
        Assert.Throws<HttpRequestException>(() => { _ = shop.ChargeAsync(new Round70FlowContextTests.Order(0), CancellationToken.None); }); // the one that this shop refuses
        await using var harness = await StartPipelineAsync(
            http,
            builder => builder
                .WithDurableFlow<Round70FlowContextTests.PipelineFlow, ParkInput>()
                .WithDurableFlow<Round70FlowContextTests.OrderFlow, Round70FlowContextTests.Order>(),
            shop);
        var bestEffort = pattern == "best effort";
        var step = bestEffort ? "run-lineage" : "charge";
        if (before)
            harness.CrashBeforeStep(step);
        else
            harness.CrashAfterStep(step);

        var run = bestEffort
            ? await harness.StartFlowAsync<Round70FlowContextTests.PipelineFlow, ParkInput>(new ParkInput(1))
            : await harness.StartFlowAsync<Round70FlowContextTests.OrderFlow, Round70FlowContextTests.Order>(new Round70FlowContextTests.Order(1));
        if (bestEffort && !before)
            await ReplyAsync();
        await harness.AdvanceAsync(TimeSpan.FromSeconds(5)); // the backoff of the crashed attempt
        Assert.Equal(2, (await run.GetStateAsync())!.Attempts);
        if (bestEffort && before)
            await ReplyAsync();

        Assert.Equal(FlowRunStatus.Succeeded, await run.WaitForFinishedAsync());
        Assert.Equal(2, (await run.GetStateAsync())!.Attempts);
        if (bestEffort)
            Assert.Equal((1, 1), (scheduler.Requests, run.StepExecutions("publish")));
        else
            Assert.Equal((2, 0, 1), (shop.Charges, shop.Refunds, shop.Shipments));

        async Task ReplyAsync()
        {
            await run.WaitForAwaitingStepAsync(step);
            await run.ReplyAsync(new Round70FlowContextTests.DagRunResult { State = Round70FlowContextTests.DagRunState.Succeeded });
        }
    }

    /// <summary>
    /// After a restart the reply finds nobody and goes to lost-subscriber recovery, and before that has stored it, the
    /// resumed run waits for it again. The run goes on once it is stored: the test does not have to move the clock.
    /// </summary>
    [Fact]
    public async Task AReplyThatMeetsTheResumedRunHalfWay_EndsItsWait()
    {
        var recovery = new HeldRecovery();
        await using var harness = await FlowTestHarness.StartAsync(options =>
        {
            options.RealTimeGuard = Guard;
            options.ConfigureAsyncResponse = builder =>
            {
                builder.WithDurableFlow<AskingFlow, ParkInput>();
                builder.Services.AddSingleton<IFlowStateStore>(provider => new HeldRecoveryStore(provider.GetRequiredService<InMemoryFlowStateStore>(), recovery));
            };
        });
        var run = await harness.StartFlowAsync<AskingFlow, ParkInput>(new ParkInput(1));
        await run.WaitForAwaitingStepAsync("ask");
        await harness.Engine.SimulateRestartAsync();
        var now = harness.Clock.GetUtcNow();

        var replying = run.ReplyAsync(new OperationResult { Status = OperationStatus.Completed });
        await recovery.Reached.WaitAsync(Guard);
        await run.ResumeAsync();
        await run.WaitForAwaitingStepAsync("ask");
        recovery.Release();
        await replying.WaitAsync(Guard);

        Assert.Equal(FlowRunStatus.Succeeded, await run.WaitForFinishedAsync());
        Assert.Equal(now, harness.Clock.GetUtcNow());
    }

    // ---------------------------------------------------------------------------------------------
    // Support.

    /// <summary>The code of a sample in this file, as the pages and remarks have it.</summary>
    private static string Sample(string name)
    {
        var source = File.ReadAllText(Path.Combine(Round69FlowStoreDocsTests.FindRepoRoot(), "tests", "AsyncResponse.Tests", $"{nameof(Round71FlowGuideTests)}.cs")).ReplaceLineEndings("\n");
        var start = source.IndexOf($"// Sample: {name}\n", StringComparison.Ordinal);
        Assert.True(start >= 0, $"this file has no sample '{name}'");
        start = source.IndexOf('\n', start);
        return Squeeze(source[start..source.IndexOf("// Sample ends", start, StringComparison.Ordinal)]);
    }

    private static string Squeeze(string text) => Regex.Replace(text, @"\s+", " ").Trim();

    private static Task<FlowTestHarness> StartPipelineAsync(HttpClient http, Action<AsyncResponseRegistrationBuilder> register, Round70FlowContextTests.Shop? shop = null)
        => FlowTestHarness.StartAsync(options =>
        {
            options.RealTimeGuard = Guard;
            options.ConfigureServices = services => services
                .AddSingleton(new Round70FlowContextTests.Dags(http))
                .AddSingleton(shop ?? new Round70FlowContextTests.Shop())
                .AddScoped<Round70FlowContextTests.PipelineFlow>();
            options.ConfigureAsyncResponse = register;
        });

    /// <summary>A payment service that recognises a request by its key. The reply to the first call for each key is lost.</summary>
    internal sealed class Payments
    {
        public ConcurrentQueue<string> CorrelationIds { get; } = new();

        /// <summary>What has really been done, by key.</summary>
        public ConcurrentDictionary<string, bool> Operations { get; } = new();

        public Task PayAsync(string replyTo, string idempotencyKey)
        {
            CorrelationIds.Enqueue(replyTo);
            return Operations.TryAdd(idempotencyKey, true)
                ? Task.FromException(new TaskCanceledException("The request was canceled due to the configured HttpClient.Timeout of 100 seconds elapsing."))
                : Task.CompletedTask;
        }
    }

    internal sealed class PayingFlow(Payments payments) : IDurableFlow<ParkInput>
    {
        public async Task ExecuteAsync(IDurableFlowContext flow, ParkInput input)
        {
            var key =
                // Sample: idempotency key
                $"{flow.FlowId}/charge"
                // Sample ends
                ;
            await flow.AwaitStepAsync<OperationResult>("charge", cid => payments.PayAsync(replyTo: cid, idempotencyKey: key));
            await flow.AwaitStepAsync<OperationResult>("tip", cid => payments.PayAsync(replyTo: cid, idempotencyKey: $"{flow.FlowId}/tip"));
        }
    }

    /// <summary>The guide's best-effort stage, and what a flow may have behind it.</summary>
    internal sealed class NightlyFlow(Round70FlowContextTests.PipelineFlow pipeline) : IDurableFlow<ParkInput>
    {
        public async Task ExecuteAsync(IDurableFlowContext flow, ParkInput input)
        {
            await pipeline.ExecuteAsync(flow, input);
            await flow.DelayAsync("settle", TimeSpan.FromHours(6));
            await flow.AwaitChildFlowAsync<ParkNoopFlow, ParkInput>("audit", input);
            await flow.DelayAsync("settle-again", TimeSpan.FromHours(6));
        }
    }

    internal sealed class AskingFlow : IDurableFlow<ParkInput>
    {
        public async Task ExecuteAsync(IDurableFlowContext flow, ParkInput input)
        {
            await flow.AwaitStepAsync<OperationResult>("ask", static _ => Task.CompletedTask, timeout: TimeSpan.FromDays(1));
            await flow.StepAsync("after", static () => Task.CompletedTask);
        }
    }

    /// <summary>Takes every request, and nothing ever comes of it.</summary>
    private sealed class AcceptingServer : HttpMessageHandler
    {
        private int _requests;

        public int Requests => Volatile.Read(ref _requests);

        protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            Interlocked.Increment(ref _requests);
            return Task.FromResult(new HttpResponseMessage(HttpStatusCode.Accepted));
        }
    }

    /// <summary>Keeps the first recovered answer from being stored until it is released.</summary>
    private sealed class HeldRecovery
    {
        private readonly TaskCompletionSource _reached = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private readonly TaskCompletionSource _released = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public Task Reached => _reached.Task;

        public void Release() => _released.SetResult();

        public Task PassAsync()
        {
            _reached.TrySetResult();
            return _released.Task;
        }
    }

    /// <summary>Recovery writes without the execution lease, which every execution has.</summary>
    private sealed class HeldRecoveryStore(IFlowStateStore inner, HeldRecovery recovery) : DelegatingFlowStateStore(inner)
    {
        public override async Task<bool> TryUpdateAsync(string flowId, FlowState state, long expectedRevision, TimeSpan ttl, string? leaseId = null, CancellationToken cancellationToken = default)
        {
            if (leaseId is null)
                await recovery.PassAsync();
            return await base.TryUpdateAsync(flowId, state, expectedRevision, ttl, leaseId, cancellationToken);
        }
    }
}
