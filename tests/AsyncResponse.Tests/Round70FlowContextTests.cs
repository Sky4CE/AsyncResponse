using System.Text;
using System.Text.Json;
using System.Text.RegularExpressions;
using AsyncResponse.Testing;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Xunit;
using static AsyncResponse.Tests.DurableFlowContextTestSupport;

namespace AsyncResponse.Tests;

/// <summary>
/// The durable-flow context: which failures are a step's own, what may run inside a trigger or a predicate, how
/// a run ends whose ledger is full, and what a context still does once its run has ended or its host stops. The
/// samples of docs/durable-flows.md run here too.
/// </summary>
public sealed class Round70FlowContextTests
{
    /// <summary>Ends a hang; no test waits for it.</summary>
    private static readonly TimeSpan Guard = TimeSpan.FromSeconds(30);

    /// <summary>The filter of docs/durable-flows.md: whether what a context call threw is a failure of the step.</summary>
    private static bool StepHasFailed(Exception ex, CancellationToken token = default)
        => ex is not (DurableFlowInterruptedException or DurableFlowLeaseLostException) && !token.IsCancellationRequested;

    // ---------------------------------------------------------------------------------------------
    // A step whose body swallowed something that left it undecided.

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AStepWhoseBodySwallowedAHostStop_IsNotCompleted(bool typed)
    {
        await using var run = await Run.StartAsync("r70-swallowed-stop");
        using var host = new StoppingHost();
        host.StopApplication();

        var first = await run.NextExecutionAsync(host.ApplicationStopping);
        var surfaced = await Record.ExceptionAsync(() => CoolDownAsync(first));

        Assert.False(await run.IsCompletedAsync("cool-down"), "the step is stored as completed, and the three-day timer in its body has not even started");
        Assert.IsType<DurableFlowInterruptedException>(surfaced);

        var second = await run.NextExecutionAsync();
        var goingOn = CoolDownAsync(second);
        await WaitForArmedTimerAsync(run.Clock, TimeSpan.FromDays(3));
        Assert.False(goingOn.IsCompleted);
        run.Clock.Advance(TimeSpan.FromDays(3));
        await goingOn.WaitAsync(Guard);
        Assert.True(await run.IsCompletedAsync("cool-down"));

        Task CoolDownAsync(DurableFlowContext flow)
        {
            return typed ? flow.StepAsync<int>("cool-down", BodyAsync) : flow.StepAsync("cool-down", async () => { await BodyAsync(); });

            async Task<int> BodyAsync()
            {
                try
                {
                    await flow.DelayAsync("three-days", TimeSpan.FromDays(3));
                }
                catch (Exception)
                {
                    // Flow code that swallows what it should not.
                }

                return 1;
            }
        }
    }

    /// <summary>
    /// A wait without a time limit has nothing to store when it is taken up again, but that this execution only waits: the
    /// process may end any time, and not over this run.
    /// </summary>
    [Fact]
    public async Task AWaitWithoutATimeLimit_IsTakenOutOfTheCountAsWell()
    {
        await using var run = await Run.StartAsync("r70-no-time-limit", ledger =>
        {
            ledger.AttemptsWithoutProgress = 3;
            ledger.Steps = Pending("ask");
            ledger.Steps["ask"].AwaitDeadlineUtc = null;
        });
        var flow = await run.NextExecutionAsync();

        var asked = flow.AwaitStepAsync<OperationResult>("ask", static _ => Task.CompletedTask);

        Assert.Equal(2, (await run.PersistedAsync()).AttemptsWithoutProgress);
        run.Channel.Last<OperationResult>().Respond(Answer("42"));
        await asked.WaitAsync(Guard);
        Assert.Null((await run.PersistedAsync()).AttemptsWithoutProgress);
    }

    /// <summary>
    /// The usual way to make a fallback durable. The channel is away for a moment when the wait in the body is
    /// taken up again: that is no reason to keep the fallback for good, with the answer on its way.
    /// </summary>
    [Fact]
    public async Task AFallbackChosenOverAFailureOfTheEngines_IsNotStored()
    {
        await using var run = await Run.StartAsync("r70-fallback", ledger => ledger.Steps = Pending("ask"));
        run.Channel.FailNextWith = new IOException("the channel is failing over");

        var first = await run.NextExecutionAsync();
        var surfaced = await Record.ExceptionAsync(() => RateAsync(first));

        Assert.False(await run.IsCompletedAsync("rate"), "the fallback is the step's result for good, and the answer is on its way");
        Assert.IsType<IOException>(surfaced);

        var second = await run.NextExecutionAsync();
        var rate = RateAsync(second);
        run.Channel.Last<OperationResult>().Respond(Answer("42"));
        Assert.Equal("42", await rate.WaitAsync(Guard));

        static Task<string> RateAsync(DurableFlowContext flow) => flow.StepAsync("rate", async () =>
        {
            try
            {
                return (await flow.AwaitStepAsync<OperationResult>("ask", _ => Task.CompletedTask)).Message!;
            }
            catch (Exception ex) when (StepHasFailed(ex))
            {
                return "fallback";
            }
        });
    }

    [Fact]
    public async Task AStepWhoseBodySwallowedItsOwnPark_SaysThatTheRunIsParked()
    {
        await using var run = await Run.StartAsync("r70-swallowed-park", transport: new RecordingDelayedTransport());
        var flow = await run.NextExecutionAsync();

        var surfaced = await Record.ExceptionAsync(() => flow.StepAsync("outer", async () =>
        {
            try
            {
                await flow.DelayAsync("three-days", TimeSpan.FromDays(3));
            }
            catch (OperationCanceledException)
            {
            }
        }));

        Assert.True(flow.IsSuspended);
        Assert.False(await run.IsCompletedAsync("outer"));
        Assert.IsAssignableFrom<DurableFlowInterruptedException>(surfaced);
    }

    // ---------------------------------------------------------------------------------------------
    // The channel cannot register a wait.

    /// <summary>
    /// Nothing has been sent, so there is nothing to compensate for, whatever the driver calls its failure:
    /// SqlClient's exhausted pool is an <see cref="InvalidOperationException"/>, a driver's own time-out may be a
    /// cancellation.
    /// </summary>
    [Theory]
    [InlineData("connection")]
    [InlineData("pool")]
    [InlineData("time-out")]
    public async Task AChannelThatCannotRegisterTheWait_IsNoFailureOfTheStep(string failure)
    {
        var outage = failure switch
        {
            "pool" => new InvalidOperationException("Timeout expired. The timeout period elapsed prior to obtaining a connection from the pool."),
            "time-out" => new TaskCanceledException("the driver gave up"),
            _ => (Exception)new IOException("the channel is failing over")
        };
        var refunds = 0;
        var sent = new List<string>();
        var script = new FlowScript(async flow =>
        {
            try
            {
                await flow.AwaitStepAsync<OperationResult>("charge", id =>
                {
                    sent.Add(id);
                    return Task.CompletedTask;
                }, timeout: TimeSpan.FromHours(1));
            }
            catch (Exception ex) when (StepHasFailed(ex))
            {
                await flow.StepAsync("refund", () =>
                {
                    refunds++;
                    return Task.CompletedTask;
                });
                throw new DurableFlowFailedException("Charge failed; refunded.", ex);
            }
        });
        var world = new World(script);
        await using var host = world.BuildHost(services => services.AddSingleton<IRecoverableAsyncResponseSubscriber>(
            provider => new BlippingChannel(provider.GetRequiredService<InMemoryAsyncResponseChannel>(), outage)));
        await world.CreateLedgerAsync("r70-first-wait");
        var executor = host.GetRequiredService<IDurableFlowExecutor>();

        var delivery = await Record.ExceptionAsync(() => executor.ExecuteAsync("r70-first-wait").WaitAsync(Guard));

        Assert.True(refunds == 0, "a run was refunded for a request that was never sent");
        Assert.Same(outage, delivery);
        Assert.Equal(FlowRunStatus.Running, (await world.LedgerAsync("r70-first-wait")).Status);
        Assert.Empty(sent);

        // The redelivery finds the channel back.
        var again = executor.ExecuteAsync("r70-first-wait");
        await Eventually(() => sent.Count == 1);
        await host.GetRequiredService<IAsyncResponsePublisher>().SetResponse(Answer("charged"), sent[0]);
        await again.WaitAsync(Guard);
        Assert.Equal(FlowRunStatus.Succeeded, (await world.LedgerAsync("r70-first-wait")).Status);
    }

    /// <summary>Retried, these would fail the same way. Flow code hears of them as of any failed step, and may go on.</summary>
    [Theory]
    [InlineData("a time-out that no timer can keep")]
    [InlineData("a payload that does not say what a late response means")]
    public async Task ARefusalThatNoRetryChanges_IsTheStepsOwn(string refusal)
    {
        var world = new World(new FlowScript(_ => Task.CompletedTask));
        await using var host = world.BuildHost();
        await using var run = await Run.StartAsync("r70-refused-wait", recoverable: host.GetRequiredService<IRecoverableAsyncResponseSubscriber>());
        var flow = await run.NextExecutionAsync();

        var thrown = await Record.ExceptionAsync(() => refusal.StartsWith("a time-out", StringComparison.Ordinal)
            ? flow.AwaitStepAsync<OperationResult>("ask", _ => Task.CompletedTask, timeout: TimeSpan.FromDays(60))
            : flow.AwaitStepAsync<SaysNothing>("ask", _ => Task.CompletedTask));

        Assert.True(thrown is ArgumentException or InvalidOperationException, $"{thrown}");
        var wentOn = false;
        await flow.StepAsync("after", () =>
        {
            wentOn = true;
            return Task.CompletedTask;
        });
        Assert.True(wentOn);
    }

    // ---------------------------------------------------------------------------------------------
    // The samples of docs/durable-flows.md.

    /// <summary>
    /// The charge fails once. Its refund is a child flow, so the run is replayed from the top while the refund is
    /// under way, at a time when the charge would succeed.
    /// </summary>
    [Fact]
    public async Task TheDocumentedCompensation_IsNotForgottenByAReplay()
    {
        var shop = new Shop();
        await using var harness = await FlowTestHarness.StartAsync(options =>
        {
            options.RealTimeGuard = Guard;
            options.ConfigureServices = services => services.AddSingleton(shop);
            options.ConfigureAsyncResponse = builder => builder.WithDurableFlow<OrderFlow, Order>().WithDurableFlow<RefundFlow, Order>();
        });

        var run = await harness.StartFlowAsync<OrderFlow, Order>(new Order(1));
        var status = await run.WaitForFinishedAsync();

        Assert.Equal((FlowRunStatus.Failed, 1, 1, 0), (status, shop.Charges, shop.Refunds, shop.Shipments));
        Assert.Contains("connection reset", (await run.GetStateAsync())!.LastMessage, StringComparison.Ordinal);
    }

    /// <summary>
    /// The most common failure of a remote call. <see cref="HttpClient"/> reports its own time-out as a
    /// cancellation, and a filter that lets every cancellation through takes it for the end of the attempt: the
    /// stage that was to be optional sinks the run.
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task TheDocumentedBestEffortStage_LetsTheFlowGoOn(bool timesOut)
    {
        using var http = new HttpClient(timesOut ? new SilentServer() : new RefusingServer()) { Timeout = timesOut ? TimeSpan.FromMilliseconds(50) : TimeSpan.FromMinutes(5) };
        var world = new World(new FlowScript(_ => Task.CompletedTask));
        await using var host = world.BuildHost(services => services.AddSingleton(new Dags(http)), builder => builder.WithDurableFlow<PipelineFlow, ParkInput>());
        await world.CreateLedgerAsync("r70-best-effort", typeof(PipelineFlow));

        await host.GetRequiredService<IDurableFlowExecutor>().ExecuteAsync("r70-best-effort").WaitAsync(Guard);

        var ledger = await world.LedgerAsync("r70-best-effort");
        Assert.Equal(FlowRunStatus.Succeeded, ledger.Status);
        Assert.True(ledger.Steps!["run-lineage"].Faulted);
        Assert.True(ledger.Steps["publish"].Completed);
    }

    /// <summary>What users copy from the page is what the two tests above run.</summary>
    [Theory]
    [InlineData("compensation")]
    [InlineData("best effort")]
    public void TheDocumentedSample_IsTheCodeTheseTestsRun(string sample)
    {
        var root = Round69FlowStoreDocsTests.FindRepoRoot();
        var source = File.ReadAllText(Path.Combine(root, "tests", "AsyncResponse.Tests", $"{nameof(Round70FlowContextTests)}.cs")).ReplaceLineEndings("\n");
        var start = source.IndexOf($"// Sample: {sample}\n", StringComparison.Ordinal);
        Assert.True(start >= 0, $"this file has no sample '{sample}'");
        start = source.IndexOf('\n', start);
        var code = source[start..source.IndexOf("// Sample ends", start, StringComparison.Ordinal)];

        Assert.Contains(Squeeze(code), Squeeze(File.ReadAllText(Path.Combine(root, "docs", "durable-flows.md"))), StringComparison.Ordinal);

        static string Squeeze(string text) => Regex.Replace(text, @"\s+", " ").Trim();
    }

    /// <summary>The filter that lets every cancellation through is nowhere recommended any more.</summary>
    [Fact]
    public void NoPageAndNoRemark_RecommendsToExcludeEveryCancellation()
    {
        var root = Round69FlowStoreDocsTests.FindRepoRoot();
        var texts = Directory.EnumerateFiles(Path.Combine(root, "docs"), "*.md")
            .Append(Path.Combine(root, "README.md"))
            .Concat(Directory.EnumerateFiles(Path.Combine(root, "src", "AsyncResponse.Abstractions"), "*.cs"));

        Assert.Empty(texts.Where(file => Regex.IsMatch(File.ReadAllText(file), @"when \(ex is not \(?OperationCanceledException")).Select(Path.GetFileName));
    }

    // ---------------------------------------------------------------------------------------------
    // A ledger without room for the record of a failure.

    /// <summary>
    /// The answer does not fit, and neither does the sentence that says so. The run ends all the same: another
    /// request would bring the same answer. Its parent hears of it once, and the log has the whole reason.
    /// </summary>
    [Theory]
    [InlineData(0)]
    [InlineData(30)]
    [InlineData(300)]
    public async Task AnAnswerThatDoesNotFit_EndsTheRun_HoweverLittleRoomItsLedgerHas(int room)
    {
        const string flowId = "r70-full-ledger";
        var full = await LedgerSizeWhileWaitingAsync();
        var requests = new List<string>();
        var log = new CollectingLogger();
        var world = new World(Script(requests), maxStateBytes: full + room);
        await using var host = world.BuildHost(services => services.AddSingleton(log.For<DurableFlowExecutor>()));
        await world.CreateLedgerAsync(flowId, shape: Shape);

        var delivery = host.GetRequiredService<IDurableFlowExecutor>().ExecuteAsync(flowId);
        await Eventually(() => requests.Count == 1);
        await host.GetRequiredService<IAsyncResponsePublisher>().SetResponse(Answer(new string('a', 1024)), requests[0]);
        await DriveAsync(world.Clock, delivery);

        var ledger = await world.LedgerAsync(flowId);
        Assert.True(ledger.Status == FlowRunStatus.Failed, "the run waits for an answer that has been consumed, and its parent is never told");
        await delivery;
        Assert.True(ledger.Steps!["remote"].Faulted);
        if (room == 300)
            Assert.StartsWith("Step 'remote' has received a response that can never be stored.", ledger.LastMessage, StringComparison.Ordinal);
        var wakeUp = Assert.Single(world.Broker.Jobs);
        Assert.Equal("r70-full-parent", wakeUp.Call.Params![0]!.Value);
        Assert.Contains(log.Messages, message => message.Contains("can never be stored", StringComparison.Ordinal));

        // The next delivery finds a run that has ended.
        await host.GetRequiredService<IDurableFlowExecutor>().ExecuteAsync(flowId).WaitAsync(Guard);
        Assert.Single(requests);

        static FlowScript Script(List<string> requests) => new(flow => flow.AwaitStepAsync<OperationResult>("remote", id =>
        {
            requests.Add(id);
            return Task.CompletedTask;
        }, timeout: TimeSpan.FromDays(7)));

        static void Shape(FlowState ledger)
        {
            ledger.ParentFlowId = "r70-full-parent";
            ledger.LastMessage = "Step 'create-workspace' completed.";
            ledger.Steps = new() { ["create-workspace"] = new FlowStepState { Completed = true, ResultJson = $"\"{new string('w', 4096)}\"" } };
        }

        // The same run once more, on a store without a limit.
        static async Task<int> LedgerSizeWhileWaitingAsync()
        {
            var requests = new List<string>();
            var world = new World(Script(requests));
            await using var host = world.BuildHost();
            await world.CreateLedgerAsync(flowId, shape: Shape);
            _ = host.GetRequiredService<IDurableFlowExecutor>().ExecuteAsync(flowId);
            await Eventually(() => requests.Count == 1);
            return Encoding.UTF8.GetByteCount(FlowStateJson.Serialize(await world.LedgerAsync(flowId)));
        }
    }

    /// <summary>
    /// The answer fits into the ledger, but not together with what the engine says about it. The answer counts: it
    /// exists nowhere else, and the run must not end over a sentence.
    /// </summary>
    [Fact]
    public async Task AnAnswerThatFitsWithoutTheEnginesWords_IsStored()
    {
        var answered = await AnswerAsync(maxStateBytes: null);
        answered.LastMessage = "50%";

        var ledger = await AnswerAsync(Encoding.UTF8.GetByteCount(FlowStateJson.Serialize(answered)));

        Assert.Equal((FlowRunStatus.Running, "50%"), (ledger.Status, ledger.LastMessage));
        Assert.Equal(answered.Steps!["remote"].ResultJson, ledger.Steps!["remote"].ResultJson);

        static async Task<FlowState> AnswerAsync(long? maxStateBytes)
        {
            await using var run = await Run.StartAsync(
                "r70-just-fits",
                state => (state.LastMessage, state.Steps) = ("50%", Pending("remote")),
                maxStateBytes: maxStateBytes);
            var flow = await run.NextExecutionAsync();
            var awaiting = flow.AwaitStepAsync<OperationResult>("remote", _ => Task.CompletedTask);
            run.Channel.Last<OperationResult>().Respond(Answer(new string('a', 1024)));
            await DriveAsync(run.Clock, awaiting);
            await Record.ExceptionAsync(() => awaiting);
            return await run.PersistedAsync();
        }
    }

    /// <summary>
    /// The remote system has answered with a failure. It is recorded without its text rather than not at all: the
    /// step must not go on waiting for an id that has been answered.
    /// </summary>
    [Fact]
    public async Task AFailureThatDoesNotFit_StillRestartsTheStep()
    {
        var steps = Pending("remote");
        var ledger = State("r70-full-failure");
        ledger.Steps = steps;
        await using var run = await Run.StartAsync(
            "r70-full-failure",
            state => state.Steps = steps,
            maxStateBytes: Encoding.UTF8.GetByteCount(FlowStateJson.Serialize(ledger)) + 100);
        var flow = await run.NextExecutionAsync();
        var awaiting = flow.AwaitStepAsync<OperationResult>("remote", _ => Task.CompletedTask);
        var failure = new InvalidOperationException(new string('r', 1000));

        run.Channel.Last<OperationResult>().Fail(failure);
        await DriveAsync(run.Clock, awaiting);

        var step = (await run.PersistedAsync()).Steps!["remote"];
        Assert.True(step.Faulted, $"the step still waits for {step.PendingCorrelationId}, which has been answered, until {step.AwaitDeadlineUtc:O}");
        var outcome = await Record.ExceptionAsync(() => awaiting);
        Assert.Same(failure, outcome is DurableFlowLeaseLostException ? outcome.InnerException : outcome);
    }

    /// <summary>
    /// The trigger has failed, and the ledger has no room for the reason. Flow code hears it all the same, decides as
    /// it would with an empty ledger, and the run ends.
    /// </summary>
    [Theory]
    [InlineData(0)]
    [InlineData(300)]
    public async Task ATriggersFailureThatDoesNotFit_ReachesFlowCode_AndTheRunCanEnd(int room)
    {
        const string flowId = "r70-full-trigger";
        var failure = new HttpRequestException(new string('r', 1000));
        Exception? heard = null;
        var full = 0;
        World world = null!;
        var script = new FlowScript(async flow =>
        {
            try
            {
                await flow.AwaitStepAsync<OperationResult>("remote", async _ =>
                {
                    full = Encoding.UTF8.GetByteCount(FlowStateJson.Serialize(await world.LedgerAsync(flowId)));
                    throw failure;
                });
            }
            catch (Exception ex) when (StepHasFailed(ex))
            {
                heard = ex;
                throw new DurableFlowFailedException("The remote system refuses the request.", ex);
            }
        });

        // Without a limit first, which tells what the ledger takes while the request is being sent.
        world = new World(script);
        Assert.Equal(FlowRunStatus.Failed, (await EndAsync()).Status);
        heard = null;
        world = new World(script, maxStateBytes: full + room);
        var ledger = await EndAsync();

        Assert.Same(failure, heard);
        Assert.Equal(FlowRunStatus.Failed, ledger.Status);
        Assert.True(ledger.Steps!["remote"].Faulted);
        Assert.Equal("r70-full-parent", Assert.Single(world.Broker.Jobs).Call.Params![0]!.Value);

        async Task<FlowState> EndAsync()
        {
            await using var host = world.BuildHost();
            await world.CreateLedgerAsync(flowId, shape: Shape);
            await Record.ExceptionAsync(() => host.GetRequiredService<IDurableFlowExecutor>().ExecuteAsync(flowId).WaitAsync(Guard));
            return await world.LedgerAsync(flowId);
        }

        static void Shape(FlowState ledger)
        {
            ledger.ParentFlowId = "r70-full-parent";
            ledger.LastMessage = "Step 'create-workspace' completed.";
        }
    }

    /// <summary>
    /// A child has failed, and what it leaves behind does not fit into its parent's ledger. The parent hears of the
    /// failure like any other parent. A replay would hear the same, from the child's own ledger.
    /// </summary>
    [Theory]
    [InlineData(0)]
    [InlineData(300)]
    public async Task AFailedChildThatDoesNotFit_StillFailsItsParent(int room)
    {
        const string flowId = "r70-full-of-child";
        var parent = State(flowId);
        Shape(parent);
        parent.FlowTypeName = typeof(ScriptedFlow).FullName;
        var world = new World(
            new(flow => flow.AwaitChildFlowAsync<ScriptedFlow, ParkInput>("child", new ParkInput(1))),
            maxStateBytes: Encoding.UTF8.GetByteCount(FlowStateJson.Serialize(parent)) + room);
        await using var host = world.BuildHost();
        await world.CreateLedgerAsync(flowId, shape: Shape);
        var child = State($"{flowId}:child");
        child.FlowTypeName = typeof(ScriptedFlow).FullName;
        (child.ParentFlowId, child.ParentStepName) = (flowId, "child");
        (child.Status, child.LastMessage) = (FlowRunStatus.Failed, "The child has given up.");
        // More than the parent has room for.
        child.Values = new() { ["left-behind"] = "1234567890" };
        Assert.True(await world.Store.TryCreateAsync(child.FlowId!, child, TimeSpan.FromDays(14)));

        await Record.ExceptionAsync(() => host.GetRequiredService<IDurableFlowExecutor>().ExecuteAsync(flowId).WaitAsync(Guard));

        var ledger = await world.LedgerAsync(flowId);
        Assert.Equal(FlowRunStatus.Failed, ledger.Status);
        Assert.False(ledger.Steps!["child"].Completed);
        Assert.True(ledger.Steps!["child"].Faulted);
        Assert.Empty(world.Observer.Completed);
        Assert.Equal("r70-full-grandparent", Assert.Single(world.Broker.Jobs).Call.Params![0]!.Value);

        static void Shape(FlowState ledger)
        {
            ledger.ParentFlowId = "r70-full-grandparent";
            ledger.LastMessage = "Step 'create-workspace' completed.";
            ledger.Steps = new()
            {
                ["child"] = new FlowStepState { ChildFlowId = $"{flowId}:child", Message = $"Waiting for child flow '{flowId}:child'." }
            };
        }
    }

    /// <summary>
    /// Nor is it progress of the parent, which goes on without that child. One that comes this far every time and ends its
    /// process then has to reach the limit of its broker.
    /// </summary>
    [Fact]
    public async Task AFailedChildThatDoesNotFit_IsNoProgress()
    {
        const string flowId = "r70-full-no-progress";
        var parent = State(flowId);
        Shape(parent);
        parent.FlowTypeName = typeof(ScriptedFlow).FullName;
        var world = new World(
            new(async flow =>
            {
                await flow.AwaitChildFlowAsync<ScriptedFlow, ParkInput>("child", new ParkInput(1), failOnChildFailure: false);
                throw new IOException("something else has failed");
            }),
            maxStateBytes: Encoding.UTF8.GetByteCount(FlowStateJson.Serialize(parent)) + 300);
        await using var host = world.BuildHost();
        await world.CreateLedgerAsync(flowId, shape: Shape);
        var child = State($"{flowId}:child");
        child.FlowTypeName = typeof(ScriptedFlow).FullName;
        (child.ParentFlowId, child.ParentStepName) = (flowId, "child");
        (child.Status, child.LastMessage) = (FlowRunStatus.Failed, "The child has given up.");
        child.Values = new() { ["left-behind"] = "1234567890" }; // more than the parent has room for
        Assert.True(await world.Store.TryCreateAsync(child.FlowId!, child, TimeSpan.FromDays(14)));

        await Assert.ThrowsAsync<IOException>(() => host.GetRequiredService<IDurableFlowExecutor>().ExecuteAsync(flowId).WaitAsync(Guard));

        var ledger = await world.LedgerAsync(flowId);
        Assert.False(ledger.Steps!["child"].Completed);
        Assert.Equal(4, ledger.AttemptsWithoutProgress);

        static void Shape(FlowState ledger)
        {
            ledger.AttemptsWithoutProgress = 3;
            ledger.Steps = new()
            {
                ["child"] = new FlowStepState { ChildFlowId = $"{flowId}:child", Message = $"Waiting for child flow '{flowId}:child'." }
            };
        }
    }

    /// <summary>
    /// The text of a failure gives way by halves until nothing is left of it, and never inside a character.
    /// </summary>
    [Theory]
    [InlineData("x")]
    [InlineData("💥")]
    public void TheTextOfAFailure_GivesWayByHalves(string character)
    {
        var whole = string.Concat(Enumerable.Repeat(character, 1000 / character.Length));
        var halves = 0;
        var before = whole;
        for (var text = FlowLedgerText.Halve(whole); text is not null; text = FlowLedgerText.Halve(text))
        {
            halves++;
            Assert.EndsWith("...", text, StringComparison.Ordinal);
            Assert.StartsWith(text[..^3], whole, StringComparison.Ordinal);
            Assert.InRange(text.Length, before.Length / 2 - 1, before.Length / 2);
            Assert.True(PortableText.IndexOfIllFormedUtf16(text) < 0);
            before = text;
        }

        Assert.Equal(5, halves);
    }

    // ---------------------------------------------------------------------------------------------
    // Context calls inside a predicate.

    /// <summary>
    /// A child's step is taken up again, and the parent's ledger cannot be read. While the wait is being ended for
    /// that, the predicate still has a progress message in hand, and its report meets the failure. The message says
    /// nothing about the step: the request is out, and stays out.
    /// </summary>
    [Fact]
    public async Task AReportThatMeetsAFailedCallOfTheEngines_LeavesTheRequestOut()
    {
        await using var run = await Run.StartAsync("r70-parent:child", ledger =>
        {
            ledger.ParentFlowId = "r70-parent";
            ledger.Steps = Pending("ask");
        });
        Assert.True(await run.Store.TryCreateAsync("r70-parent", State("r70-parent"), TimeSpan.FromDays(14)));
        var sent = 0;
        run.Store.FailNextLoadOf = "r70-parent";
        run.Channel.InHandAtTheEnd = new OperationResult { Status = OperationStatus.Running, Message = "50%" };

        var first = await run.NextExecutionAsync();
        var surfaced = await Record.ExceptionAsync(() => AskAsync(first).WaitAsync(Guard));

        Assert.True(run.Channel.Last<OperationResult>().Judged, "the predicate was not asked");
        var step = (await run.PersistedAsync()).Steps!["ask"];
        Assert.False(step.Faulted, "the step counts as failed, and its request is sent a second time");
        Assert.Equal("cid-in-flight", step.PendingCorrelationId);
        Assert.IsType<TimeoutException>(surfaced);
        Assert.Equal("kept", run.Channel.Last<OperationResult>().Registration);

        run.Channel.InHandAtTheEnd = null;
        var second = AskAsync(await run.NextExecutionAsync());
        run.Channel.Last<OperationResult>().Respond(Answer("the answer"));
        Assert.Equal("the answer", (await second.WaitAsync(Guard)).Message);
        Assert.Equal(0, sent);

        Task<OperationResult> AskAsync(DurableFlowContext flow) => flow.AwaitStepAsync<OperationResult>(
            "ask",
            _ =>
            {
                sent++;
                return Task.CompletedTask;
            },
            until: async message =>
            {
                if (message.Status != OperationStatus.Running)
                    return true;
                await flow.ReportProgressAsync(message.Message!);
                return false;
            });
    }

    /// <summary>
    /// The caller gives the wait up, and the predicate reports the message it still has in hand under the same token.
    /// That it is refused says nothing about the step either.
    /// </summary>
    [Fact]
    public async Task AReportCancelledTogetherWithItsStep_LeavesTheRequestOut()
    {
        await using var run = await Run.StartAsync("r70-cancelled-report");
        run.Channel.InHandAtTheEnd = new OperationResult { Status = OperationStatus.Running, Message = "50%" };
        using var caller = new CancellationTokenSource();
        var flow = await run.NextExecutionAsync();
        var awaiting = flow.AwaitStepAsync<OperationResult>(
            "ask",
            _ => Task.CompletedTask,
            until: async message =>
            {
                await flow.ReportProgressAsync(message.Message!, caller.Token);
                return false;
            },
            cancellationToken: caller.Token);

        await caller.CancelAsync();

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => awaiting.WaitAsync(Guard));
        Assert.True(run.Channel.Last<OperationResult>().Judged, "the predicate was not asked");
        var step = (await run.PersistedAsync()).Steps!["ask"];
        Assert.False(step.Faulted, "the step counts as failed, and its request is sent a second time");
        Assert.NotNull(step.PendingCorrelationId);
    }

    /// <summary>
    /// The trigger has swallowed the refusal of a timer, and the step waits. Whatever the predicate asks of the
    /// context fails from then on, so no message can be judged any more, the answer included. The wait ends with
    /// the first of them.
    /// </summary>
    [Fact]
    public async Task AWaitWhosePredicateCannotJudgeAnyMore_Ends()
    {
        await using var run = await Run.StartAsync("r70-cannot-judge", transport: new RecordingDelayedTransport());
        var flow = await run.NextExecutionAsync();
        var awaiting = flow.AwaitStepAsync<OperationResult>(
            "ask",
            async _ =>
            {
                try
                {
                    await flow.DelayAsync("three-days", TimeSpan.FromDays(3));
                }
                catch (InvalidOperationException)
                {
                }
            },
            until: async message =>
            {
                await flow.ReportProgressAsync(message.Message!);
                return message.Status != OperationStatus.Running;
            });

        Assert.False(await run.Channel.Last<OperationResult>().JudgeAsync(new OperationResult { Status = OperationStatus.Running, Message = "50%" }));

        var surfaced = await Record.ExceptionAsync(() => awaiting.WaitAsync(Guard));
        Assert.Contains("trigger of step 'ask'", Assert.IsType<InvalidOperationException>(surfaced).Message, StringComparison.Ordinal);
        var step = (await run.PersistedAsync()).Steps!["ask"];
        Assert.False(step.Faulted);
        Assert.NotNull(step.PendingCorrelationId);
        Assert.Equal("kept", run.Channel.Last<OperationResult>().Registration);
        Assert.Contains(run.Log.Messages, message => message.Contains("the message is lost", StringComparison.Ordinal));
    }

    /// <summary>
    /// The predicate runs a step for the final message, to do something only once. The answer completes the wait, and
    /// the run goes on: no answer is lost, and no request sent again.
    /// </summary>
    [Fact]
    public async Task AStepInsideAPredicate_DoesNotCostTheAnswer()
    {
        const string flowId = "r70-announces";
        var requests = new List<string>();
        var mails = 0;
        var world = new World(new(flow => flow.AwaitStepAsync<OperationResult>(
            "ask",
            id =>
            {
                requests.Add(id);
                return Task.CompletedTask;
            },
            until: async message =>
            {
                if (message.Status == OperationStatus.Running)
                    return false;

                await flow.StepAsync("announce", () =>
                {
                    mails++;
                    return Task.CompletedTask;
                });
                return true;
            })));
        await using var host = world.BuildHost();
        await world.CreateLedgerAsync(flowId);
        var publisher = host.GetRequiredService<IAsyncResponsePublisher>();

        var delivery = host.GetRequiredService<IDurableFlowExecutor>().ExecuteAsync(flowId);
        await Eventually(() => requests.Count == 1);
        await publisher.SetResponse(Progress("50%"), requests[0]);
        await publisher.SetResponse(Answer("done"), requests[0]);
        await delivery.WaitAsync(Guard);

        var ledger = await world.LedgerAsync(flowId);
        Assert.Equal(FlowRunStatus.Succeeded, ledger.Status);
        Assert.True(ledger.Steps!["announce"].Completed);
        Assert.Equal((1, 1), (requests.Count, mails));
    }

    /// <summary>A step runs once, a predicate once per message. A later message finds the step completed.</summary>
    [Theory]
    [InlineData("local")]
    [InlineData("typed")]
    public async Task AStepInsideAPredicate_RunsForTheFirstMessage_AndAnswersTheNextFromItsCheckpoint(string kind)
    {
        await using var run = await Run.StartAsync("r70-step-for-messages");
        var ran = 0;
        var flow = await run.NextExecutionAsync();
        var awaiting = flow.AwaitStepAsync<OperationResult>("ask", _ => Task.CompletedTask, until: async message =>
        {
            await StartAStepAsync(flow, kind, "announce", () => ran++);
            return message.Status != OperationStatus.Running;
        });
        var wait = run.Channel.Last<OperationResult>();

        Assert.False(await wait.JudgeAsync(Progress("50%")));
        Assert.True(await run.IsCompletedAsync("announce"));
        Assert.False(await wait.JudgeAsync(Progress("80%")));
        Assert.True(await wait.JudgeAsync(Answer("done")));
        wait.Respond(Answer("done"));

        Assert.Equal("done", (await awaiting.WaitAsync(Guard)).Message);
        Assert.Equal(1, ran);
        // Its name is taken for the rest of the flow, as every step's is.
        var reused = await Record.ExceptionAsync(() => flow.StepAsync("announce", () => Task.CompletedTask));
        Assert.Contains("already used", Assert.IsType<InvalidOperationException>(reused).Message, StringComparison.Ordinal);
        await flow.FlushProgressAsync();
    }

    /// <summary>
    /// Two items in one message, one name for both steps: the second would be skipped without a word. That is the
    /// mistake it is outside of a predicate.
    /// </summary>
    [Fact]
    public async Task ANameUsedTwiceForOneMessage_IsRefused()
    {
        await using var run = await Run.StartAsync("r70-one-name-for-two");
        var flow = await run.NextExecutionAsync();
        _ = flow.AwaitStepAsync<OperationResult>("ask", _ => Task.CompletedTask, until: async _ =>
        {
            for (var item = 0; item < 2; item++)
                await flow.StepAsync("send", () => Task.CompletedTask);
            return true;
        });

        var refused = await Record.ExceptionAsync(() => run.Channel.Last<OperationResult>().JudgeAsync(Answer("two items")));

        Assert.Contains("already used", Assert.IsType<InvalidOperationException>(refused).Message, StringComparison.Ordinal);
    }

    /// <summary>What the body of such a step throws is the predicate's own failure: it fails the wait, as on every channel.</summary>
    [Fact]
    public async Task AFailureOfAStepInsideAPredicate_IsThePredicatesOwn()
    {
        await using var run = await Run.StartAsync("r70-predicate-fails");
        var failure = new HttpRequestException("the mail server is away");
        var flow = await run.NextExecutionAsync();
        var awaiting = flow.AwaitStepAsync<OperationResult>("ask", _ => Task.CompletedTask, until: async _ =>
        {
            await flow.StepAsync("announce", () => throw failure);
            return true;
        });

        Assert.Same(failure, await Record.ExceptionAsync(() => run.Channel.Last<OperationResult>().JudgeAsync(Answer("the answer"))));
        run.Channel.Last<OperationResult>().Fail(failure);

        Assert.Same(failure, await Record.ExceptionAsync(() => awaiting.WaitAsync(Guard)));
        Assert.True((await run.PersistedAsync()).Steps!["ask"].Faulted);
        await flow.StepAsync("compensate", () => Task.CompletedTask);
    }

    /// <summary>
    /// What waits has no place in a predicate, directly or in the body of a step there: the next messages would wait
    /// behind it, and a call that suspends the run would take the message with it. The request stays out.
    /// </summary>
    [Theory]
    [InlineData("awaited", false)]
    [InlineData("timer", false)]
    [InlineData("timer", true)]
    [InlineData("due time", false)]
    [InlineData("child", false)]
    [InlineData("child", true)]
    public async Task AWaitInsideAPredicate_IsRefused(string kind, bool insideAStep)
    {
        await using var run = await Run.StartAsync("r70-wait-in-predicate", transport: new RecordingDelayedTransport());
        var sent = 0;
        var flow = await run.NextExecutionAsync();
        var awaiting = AskAsync(flow);

        var judging = run.Channel.Last<OperationResult>().JudgeAsync(Answer("the answer"));
        await Eventually(() => judging.IsCompleted || run.Channel.CorrelationIds.Count > 1);
        Assert.True(judging.IsCompleted, "the step inside the predicate waits for an answer of its own");
        Assert.False(await judging);

        var refused = Assert.IsType<InvalidOperationException>(await Record.ExceptionAsync(() => awaiting.WaitAsync(Guard)));
        Assert.Contains("'announce'", refused.Message, StringComparison.Ordinal);
        Assert.Contains("predicate of step 'ask'", refused.Message, StringComparison.Ordinal);
        // Whatever flow code makes of it, the attempt ends as retriable, and a corrected flow goes on from here.
        Assert.Same(refused, await Record.ExceptionAsync(() => flow.StepAsync("refund", () => Task.CompletedTask)));
        Assert.Same(refused, await Record.ExceptionAsync(flow.FlushProgressAsync));
        Assert.False((await run.PersistedAsync()).Steps!["ask"].Faulted);
        Assert.Null(await run.Store.LoadAsync("r70-wait-in-predicate:announce"));

        _ = AskAsync(await run.NextExecutionAsync());
        Assert.Equal(1, sent);

        Task<OperationResult> AskAsync(DurableFlowContext flow) => flow.AwaitStepAsync<OperationResult>(
            "ask",
            _ =>
            {
                sent++;
                return Task.CompletedTask;
            },
            until: async _ =>
            {
                if (insideAStep)
                    await flow.StepAsync("outer", () => StartAStepAsync(flow, kind, "announce", () => { }));
                else
                    await StartAStepAsync(flow, kind, "announce", () => { });
                return true;
            },
            timeout: TimeSpan.FromDays(7));
    }

    /// <summary>A child flow that has ended is no wait: its outcome is there.</summary>
    [Fact]
    public async Task AFinishedChild_AnswersInsideAPredicate()
    {
        await using var run = await Run.StartAsync("r70-child-in-predicate", ledger => ledger.Steps = new()
        {
            ["audit"] = new FlowStepState { ChildFlowId = "r70-child-in-predicate:audit" }
        });
        var child = State("r70-child-in-predicate:audit", parent: "r70-child-in-predicate", status: FlowRunStatus.Succeeded);
        child.ParentStepName = "audit";
        child.InputJson = JsonSerializer.Serialize(new ParkInput(1));
        Assert.True(await run.Store.TryCreateAsync(child.FlowId!, child, TimeSpan.FromDays(14)));
        var flow = await run.NextExecutionAsync();
        var awaiting = flow.AwaitStepAsync<OperationResult>("ask", _ => Task.CompletedTask, until: async _ =>
            (await flow.AwaitChildFlowAsync<ParkNoopFlow, ParkInput>("audit", new ParkInput(1))).Status == FlowRunStatus.Succeeded);

        Assert.True(await run.Channel.Last<OperationResult>().JudgeAsync(Answer("done")));
        run.Channel.Last<OperationResult>().Respond(Answer("done"));

        Assert.Equal("done", (await awaiting.WaitAsync(Guard)).Message);
        Assert.True(await run.IsCompletedAsync("audit"));
    }

    /// <summary>What a predicate may do with the context: read and set values, and report progress.</summary>
    [Fact]
    public async Task ValuesAndReports_GoOnWorkingInsideAPredicateAndATrigger()
    {
        await using var run = await Run.StartAsync("r70-values-inside");
        var flow = await run.NextExecutionAsync();
        await flow.SetValueAsync("seen", 0);
        var awaiting = flow.AwaitStepAsync<OperationResult>(
            "ask",
            async _ =>
            {
                await flow.SetValueAsync("asked", true);
                await flow.ReportProgressAsync("asked");
            },
            until: async message =>
            {
                await flow.SetValueAsync("seen", flow.GetValue<int>("seen") + 1);
                await flow.ReportProgressAsync(message.Message!);
                return message.Status != OperationStatus.Running;
            });

        Assert.False(await run.Channel.Last<OperationResult>().JudgeAsync(new OperationResult { Status = OperationStatus.Running, Message = "50%" }));
        Assert.True(await run.Channel.Last<OperationResult>().JudgeAsync(Answer("done")));
        run.Channel.Last<OperationResult>().Respond(Answer("done"));

        Assert.Equal("done", (await awaiting.WaitAsync(Guard)).Message);
        Assert.True(flow.GetValue<bool>("asked"));
        Assert.Equal(2, flow.GetValue<int>("seen"));
    }

    /// <summary>
    /// The in-memory transport runs a job in the execution context of the code that published it. A flow that is
    /// started from inside another run's predicate is that other run's affair in nothing.
    /// </summary>
    [Fact]
    public async Task ARunStartedFromInsideAnotherRunsPredicate_RunsItsSteps()
    {
        await using var run = await Run.StartAsync("r70-starts-another");
        await using var other = await Run.StartAsync("r70-other");
        ExecutionContext? published = null;
        var flow = await run.NextExecutionAsync();
        _ = flow.AwaitStepAsync<OperationResult>("ask", _ => Task.CompletedTask, until: _ =>
        {
            published = ExecutionContext.Capture();
            return false;
        });
        Assert.False(await run.Channel.Last<OperationResult>().JudgeAsync(Answer("start the other one")));

        var second = await other.NextExecutionAsync();
        Task? working = null;
        ExecutionContext.Run(published!, _ => working = second.StepAsync("outer", () => second.StepAsync("inner", () => Task.CompletedTask)), null);
        await working!.WaitAsync(Guard);

        Assert.True(await other.IsCompletedAsync("outer"));
    }

    // ---------------------------------------------------------------------------------------------
    // Context calls inside a trigger.

    /// <summary>The trigger sends its request and then records that in a step. A redelivery finds the request out.</summary>
    [Theory]
    [InlineData("local")]
    [InlineData("typed")]
    public async Task ATriggerThatRunsAStep_SendsItsRequestOnce(string kind)
    {
        await using var run = await Run.StartAsync("r70-audited-request");
        var (posted, audited) = (0, 0);

        _ = AskAsync(await run.NextExecutionAsync());
        var redelivery = AskAsync(await run.NextExecutionAsync());

        Assert.Equal((1, 1), (posted, audited));
        run.Channel.Last<OperationResult>().Respond(Answer("done"));
        Assert.Equal("done", (await redelivery.WaitAsync(Guard)).Message);

        Task<OperationResult> AskAsync(DurableFlowContext flow) => flow.AwaitStepAsync<OperationResult>("ask", async _ =>
        {
            posted++;
            await StartAStepAsync(flow, kind, "audit", () => audited++);
        });
    }

    /// <summary>
    /// After a time-out the trigger runs again for a new request, and a step inside it answers from its checkpoint. If
    /// that step is what sends the request, nobody learns the new id, so an operator is told.
    /// </summary>
    [Theory]
    [InlineData("local")]
    [InlineData("typed")]
    public async Task ATriggerThatRunsAgain_SaysWhichStepWasSkipped(string kind)
    {
        await using var run = await Run.StartAsync("r70-skipped-request");
        var sent = 0;
        var first = AskAsync(await run.NextExecutionAsync());
        run.Channel.Last<OperationResult>().Fail(new TimeoutException("nobody answers"));
        await Assert.ThrowsAsync<TimeoutException>(() => first.EndsAsync());
        Assert.DoesNotContain(run.Log.Messages, Tells);

        _ = AskAsync(await run.NextExecutionAsync());

        Assert.Equal((1, 2), (sent, run.Channel.CorrelationIds.Count));
        var warning = Assert.Single(run.Log.Messages, Tells);
        Assert.Contains("'ask'", warning, StringComparison.Ordinal);
        Assert.Contains("'send'", warning, StringComparison.Ordinal);

        Task<OperationResult> AskAsync(DurableFlowContext flow)
            => flow.AwaitStepAsync<OperationResult>("ask", _ => StartAStepAsync(flow, kind, "send", () => sent++));

        static bool Tells(string message) => message.Contains("nothing has been sent", StringComparison.Ordinal);
    }

    /// <summary>
    /// After a time-out the trigger runs again under a new correlation id. An awaited step inside it would be answered
    /// from its checkpoint then, and its own request not be sent again.
    /// </summary>
    [Fact]
    public async Task AnAwaitedStepInsideATrigger_IsRefused_AndTheTriggerRunsAgain()
    {
        await using var run = await Run.StartAsync("r70-step-in-trigger");
        var flow = await run.NextExecutionAsync();

        var asking = flow.AwaitStepAsync<OperationResult>("ask", _ => StartAStepAsync(flow, "awaited", "clearance", () => { }), timeout: TimeSpan.FromDays(7));
        await Eventually(() => asking.IsCompleted || run.Channel.CorrelationIds.Count > 1);

        Assert.True(asking.IsCompleted, "the step inside the trigger waits for an answer of its own");
        var refused = Assert.IsType<InvalidOperationException>(await Record.ExceptionAsync(() => asking));
        Assert.Contains("'clearance'", refused.Message, StringComparison.Ordinal);
        Assert.Contains("trigger of step 'ask'", refused.Message, StringComparison.Ordinal);
        Assert.Same(refused, await Record.ExceptionAsync(flow.FlushProgressAsync));
        var steps = (await run.PersistedAsync()).Steps!;
        Assert.Equal(["ask"], steps.Keys);
        Assert.True(steps["ask"].Faulted);

        // A corrected flow sends its request at once.
        var sent = false;
        _ = (await run.NextExecutionAsync()).AwaitStepAsync<OperationResult>("ask", _ =>
        {
            sent = true;
            return Task.CompletedTask;
        });
        Assert.True(sent);
    }

    /// <summary>
    /// A process that dies while the trigger waits leaves the step pending on a request that was never sent. For a
    /// short timer that is a risk one can take, for a day it is not, whether the transport would wait it out in
    /// process or on a delayed message.
    /// </summary>
    [Fact]
    public async Task ALongTimerInsideATrigger_IsRefused_OnATransportWithoutDelayedDelivery()
    {
        await using var run = await Run.StartAsync("r70-timer-in-trigger", transport: new RecordingTransport());
        var flow = await run.NextExecutionAsync();

        var asking = flow.AwaitStepAsync<OperationResult>("ask", _ => flow.DelayAsync("cooling-off", TimeSpan.FromDays(1)), timeout: TimeSpan.FromDays(7));
        await Eventually(() => asking.IsCompleted || run.Clock.NextTimerDueAt <= run.Clock.GetUtcNow() + TimeSpan.FromDays(1));

        Assert.True(asking.IsCompleted, "the trigger sleeps for a day with its step marked as waiting for the answer");
        Assert.Contains("trigger of step 'ask'", Assert.IsType<InvalidOperationException>(await Record.ExceptionAsync(() => asking)).Message, StringComparison.Ordinal);
        Assert.True((await run.PersistedAsync()).Steps!["ask"].Faulted);
    }

    [Fact]
    public async Task ATrigger_RunsUnderItsStepsCorrelationId()
    {
        await using var run = await Run.StartAsync("r70-ambient-id");
        var flow = await run.NextExecutionAsync();
        // A flow that a worker job has started finds that job's id.
        AsyncResponseContext.SetCorrelationId("the-outer-request");
        (string? Told, string? Ambient) trigger = default;

        var awaiting = flow.AwaitStepAsync<OperationResult>("ask", async id =>
        {
            await Task.Yield();
            trigger = (id, AsyncResponseContext.CorrelationId);
            run.Channel.Last<OperationResult>().Respond(Answer("done"));
        });
        await awaiting.WaitAsync(Guard);

        Assert.NotNull(trigger.Told);
        Assert.Equal(trigger.Told, trigger.Ambient);
        Assert.Equal("the-outer-request", AsyncResponseContext.CorrelationId);
    }

    // ---------------------------------------------------------------------------------------------
    // A response that is stored without the lease.

    /// <summary>
    /// One write of the completed step fails, and the response is stored without the lease. No execution completes
    /// that step any more, so observers hear of it now or never.
    /// </summary>
    [Fact]
    public async Task AResponseStoredWithoutTheLease_IsReportedAsACompletedStep()
    {
        await using var run = await Run.StartAsync("r70-completed-event");
        var flow = await run.NextExecutionAsync();
        var awaiting = flow.AwaitStepAsync<OperationResult>("ask", _ => Task.CompletedTask, timeout: TimeSpan.FromDays(1));
        run.Store.FailNextFencedWrite = true;
        run.Channel.Last<OperationResult>().Respond(Answer("42"));

        Assert.IsType<DurableFlowLeaseLostException>(await Record.ExceptionAsync(() => awaiting.WaitAsync(Guard)));

        Assert.True(await run.IsCompletedAsync("ask"));
        var completed = Assert.Single(run.Observer.Completed);
        Assert.Equal(("ask", DurableFlowStepKind.Awaited, run.Channel.CorrelationIds[0]), (completed.StepName, completed.Kind, completed.CorrelationId));
        var replay = await run.NextExecutionAsync();
        Assert.Equal("42", (await replay.AwaitStepAsync<OperationResult>("ask", _ => Task.CompletedTask)).Message);
        Assert.Single(run.Observer.Completed);
    }

    /// <summary>
    /// The write of the completed step lands and only its reply is lost, the most ordinary failure of a checkpoint.
    /// The response is in the ledger, and nobody is told that it was discarded. The execution finds it there and goes on.
    /// </summary>
    [Fact]
    public async Task AResponseWhoseCheckpointLanded_IsNotReportedAsDiscarded()
    {
        await using var run = await Run.StartAsync("r70-landed");
        var flow = await run.NextExecutionAsync();
        var awaiting = flow.AwaitStepAsync<OperationResult>("ask", _ => Task.CompletedTask, timeout: TimeSpan.FromDays(1));
        // The call takes time, as real ones do.
        run.Store.LoseNextFencedReplyAfter = () => run.Clock.Advance(TimeSpan.FromSeconds(1));
        run.Channel.Last<OperationResult>().Respond(Answer("42"));
        await WaitForArmedTimerAsync(run.Clock, TimeSpan.FromSeconds(1));
        run.Clock.Advance(TimeSpan.FromSeconds(1));

        Assert.Equal("42", (await awaiting.WaitAsync(Guard)).Message);

        Assert.True(await run.IsCompletedAsync("ask"));
        Assert.DoesNotContain(run.Log.Messages, message => message.Contains("discarded", StringComparison.Ordinal));
        Assert.Single(run.Observer.Completed);
    }

    /// <summary>The observer that hears of it may throw, which must not hide from the flow that it has lost the run.</summary>
    [Fact]
    public async Task AnObserverThatThrowsOverAResponseStoredWithoutTheLease_DoesNotHideTheLostLease()
    {
        await using var run = await Run.StartAsync("r70-throwing-observer");
        var failure = new InvalidOperationException("telemetry is down");
        run.Observer.OnCompleted = () => throw failure;
        var flow = await run.NextExecutionAsync();
        var awaiting = flow.AwaitStepAsync<OperationResult>("ask", _ => Task.CompletedTask, timeout: TimeSpan.FromDays(1));
        run.Store.FailNextFencedWrite = true;
        run.Channel.Last<OperationResult>().Respond(Answer("42"));

        var surfaced = await Record.ExceptionAsync(() => awaiting.WaitAsync(Guard));

        Assert.Same(failure, Assert.IsType<DurableFlowLeaseLostException>(surfaced).InnerException);
        Assert.True(await run.IsCompletedAsync("ask"));
    }

    // ---------------------------------------------------------------------------------------------
    // The run has ended, and flow code has left something running.

    /// <summary>
    /// Telling the parent takes as long as the broker does, and the lease is held until then. A call that flow code
    /// has left running must not put its text over the outcome's, nor run a step of a run that is over.
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task OnceTheRunHasEnded_NoCallWritesOrRunsAStep(bool failed)
    {
        IDurableFlowContext? context = null;
        var world = new World(new FlowScript(async flow =>
        {
            context = flow;
            await flow.StepAsync("before", () => Task.CompletedTask);
            if (failed)
                throw new DurableFlowFailedException("card declined");
        }));
        var ran = false;
        var late = new List<Exception?>();
        world.Observer.OnFinished = async () =>
        {
            late.Add(await Record.ExceptionAsync(() => context!.ReportProgressAsync("still working")));
            late.Add(await Record.ExceptionAsync(() => context!.SetValueAsync("late", 1)));
            late.Add(await Record.ExceptionAsync(() => context!.StepAsync("late", () =>
            {
                ran = true;
                return Task.CompletedTask;
            })));
        };
        await using var host = world.BuildHost();
        await world.CreateLedgerAsync("r70-late-call");

        await host.GetRequiredService<IDurableFlowExecutor>().ExecuteAsync("r70-late-call").WaitAsync(Guard);

        Assert.False(ran, "a step ran on a run that has ended");
        var ledger = await world.LedgerAsync("r70-late-call");
        Assert.Equal(failed ? (FlowRunStatus.Failed, "card declined") : (FlowRunStatus.Succeeded, "Flow completed."), (ledger.Status, ledger.LastMessage));
        Assert.Null(ledger.Values);
        Assert.Equal(["before"], ledger.Steps!.Keys);
        Assert.Equal(3, late.Count);
        Assert.All(late, refused => Assert.Contains("has ended", Assert.IsType<DurableFlowLeaseLostException>(refused).Message, StringComparison.Ordinal));
    }

    /// <summary>A write that was queued behind the one that ends the run finds the run ended when its turn comes.</summary>
    [Fact]
    public async Task AWriteQueuedBehindTheRunsEnd_IsRefused()
    {
        IDurableFlowContext? context = null;
        var world = new World(new FlowScript(flow =>
        {
            context = flow;
            _ = flow.SetValueAsync("early", 1);
            throw new DurableFlowFailedException("card declined");
        }));
        await using var host = world.BuildHost();
        await world.CreateLedgerAsync("r70-queued-write");
        world.Store.HoldNextWriteWith = static ledger => ledger.Values is not null;

        Task? late = null;
        Exception? refused = null;
        // The lease is held until observers have been told, so the late write gets its turn.
        world.Observer.OnFinished = async () => refused = await Record.ExceptionAsync(() => late!.WaitAsync(Guard));

        // Runs up to the write that ends the run, which waits behind the held one.
        var delivery = host.GetRequiredService<IDurableFlowExecutor>().ExecuteAsync("r70-queued-write");
        Assert.False(delivery.IsCompleted);
        late = context!.SetValueAsync("late", 2);
        world.Store.ReleaseHeldWrite();
        await delivery.WaitAsync(Guard);

        Assert.Contains("has ended", Assert.IsType<DurableFlowLeaseLostException>(refused).Message, StringComparison.Ordinal);
        var ledger = await world.LedgerAsync("r70-queued-write");
        Assert.Equal((FlowRunStatus.Failed, "card declined"), (ledger.Status, ledger.LastMessage));
        Assert.Equal(["early"], ledger.Values!.Keys);
    }

    /// <summary>
    /// The flow has not awaited its last step. The engine does: what the step has done is stored while the run is
    /// still held, and no delivery repeats it.
    /// </summary>
    [Fact]
    public async Task AFlowThatReturnsWhileAStepIsRunning_EndsWithThatStepDone()
    {
        var mayShip = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var shipped = 0;
        var world = new World(new FlowScript(flow =>
        {
            _ = flow.StepAsync("ship", () => flow.StepAsync("label", async () =>
            {
                await mayShip.Task;
                shipped++;
            }));
            return Task.CompletedTask;
        }));
        await using var host = world.BuildHost();
        await world.CreateLedgerAsync("r70-left-running");

        var delivery = host.GetRequiredService<IDurableFlowExecutor>().ExecuteAsync("r70-left-running");
        mayShip.SetResult();
        await delivery.WaitAsync(Guard);

        var ledger = await world.LedgerAsync("r70-left-running");
        Assert.Equal((FlowRunStatus.Succeeded, "Flow completed."), (ledger.Status, ledger.LastMessage));
        Assert.True(ledger.Steps!["ship"].Completed);
        Assert.True(ledger.Steps!["label"].Completed);
        Assert.Equal(1, shipped);
    }

    /// <summary>The step fails after the flow has returned: that is what the flow would have ended with, had it awaited the step.</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AStepLeftRunning_EndsTheRunLikeOneThatWasAwaited_WhenItFails(bool forGood)
    {
        Exception failure = forGood ? new DurableFlowFailedException("the address does not exist") : new HttpRequestException("the courier does not answer");
        var mayShip = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var world = new World(new FlowScript(flow =>
        {
            _ = flow.StepAsync("ship", () => mayShip.Task);
            return Task.CompletedTask;
        }));
        await using var host = world.BuildHost();
        await world.CreateLedgerAsync("r70-left-failing");

        var delivery = host.GetRequiredService<IDurableFlowExecutor>().ExecuteAsync("r70-left-failing");
        mayShip.SetException(failure);
        var ended = await Record.ExceptionAsync(() => delivery.WaitAsync(Guard));

        var ledger = await world.LedgerAsync("r70-left-failing");
        Assert.Equal((forGood ? FlowRunStatus.Failed : FlowRunStatus.Running, failure.Message), (ledger.Status, ledger.LastMessage));
        Assert.Same(forGood ? null : failure, ended);
    }

    /// <summary>
    /// The flow limits a wait with <c>Task.WhenAny</c> and a delay, and returns when the time is up. The wait ends with
    /// it: nobody listens any more, and nothing is registered that would wake a finished run.
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AFlowThatStopsWaitingForAnAnswer_EndsWithoutAWaiter(bool insideALocalStep)
    {
        const string flowId = "r70-soft-limit";
        var requests = new List<string>();
        var timeIsUp = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var log = new CollectingLogger();
        var world = new World(new FlowScript(async flow =>
        {
            Task AskAsync() => flow.AwaitStepAsync<OperationResult>("approval", id =>
            {
                requests.Add(id);
                return Task.CompletedTask;
            });
            var approval = insideALocalStep ? flow.StepAsync("ask", AskAsync) : AskAsync();
            if (await Task.WhenAny(approval, timeIsUp.Task) != approval)
                await flow.SetValueAsync("outcome", "nobody was there");
        }));
        await using var host = world.BuildHost(services => services.AddSingleton(log.For<DurableFlowExecutor>()));
        await world.CreateLedgerAsync(flowId);

        var delivery = host.GetRequiredService<IDurableFlowExecutor>().ExecuteAsync(flowId);
        await Eventually(() => requests.Count == 1);
        timeIsUp.SetResult();
        await delivery.WaitAsync(Guard);

        var ledger = await world.LedgerAsync(flowId);
        Assert.Equal((FlowRunStatus.Succeeded, "Flow completed."), (ledger.Status, ledger.LastMessage));
        Assert.Equal(0, await host.GetRequiredService<InMemoryAsyncResponseChannel>().CountActiveSubscribersAsync(requests[0]));
        Assert.Empty(await host.GetRequiredService<IRecoveryStateStore>().GetAllAsync(requests[0]));
        world.Clock.Advance(TimeSpan.FromMinutes(1)); // The channel remembers a wait that has ended for a moment.
        Assert.Null(world.Clock.NextTimerDueAt);
        Assert.Contains("'approval'", Assert.Single(log.Messages, static message => message.Contains("given up", StringComparison.Ordinal)), StringComparison.Ordinal);
    }

    /// <summary>
    /// The trigger never returns, and knows nothing of a flow that has ended. Its attempt is over a minute later. The next
    /// one finds a wait that it can give up.
    /// </summary>
    [Fact]
    public async Task AFlowThatEndsWhileATriggerHangs_FailsThatAttempt_AfterAMinute()
    {
        const string flowId = "r70-trigger-hangs";
        var requests = new List<string>();
        var hangs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var timeIsUp = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var log = new CollectingLogger();
        var world = new World(new FlowScript(async flow =>
        {
            var approval = flow.AwaitStepAsync<OperationResult>("approval", id =>
            {
                requests.Add(id);
                return hangs.Task;
            });
            await Task.WhenAny(approval, timeIsUp.Task);
        }));
        await using var host = world.BuildHost(services => services.AddSingleton(log.For<DurableFlowExecutor>()));
        await world.CreateLedgerAsync(flowId);
        var executor = host.GetRequiredService<IDurableFlowExecutor>();
        var registrations = host.GetRequiredService<IRecoveryStateStore>();

        var first = executor.ExecuteAsync(flowId);
        await Eventually(() => requests.Count == 1);
        var isOver = world.Clock.GetUtcNow() + DurableFlowContext.TriggerLimit;
        var timers = world.Clock.CountTimersOf(EngineGuardTimers.Owner);
        timeIsUp.SetResult();
        await Eventually(() => world.Clock.CountTimersOf(EngineGuardTimers.Owner) > timers); // the limit
        world.Clock.AdvanceTo(isOver - TimeSpan.FromSeconds(1));
        Assert.False(first.IsCompleted, "the trigger was not waited for");
        world.Clock.AdvanceTo(isOver);

        Assert.Contains("'approval'", (await Assert.ThrowsAsync<TimeoutException>(() => first.EndsAsync())).Message, StringComparison.Ordinal);
        var ledger = await world.LedgerAsync(flowId);
        Assert.Equal((FlowRunStatus.Running, requests[0], false), (ledger.Status, ledger.Steps!["approval"].PendingCorrelationId, ledger.Steps["approval"].Faulted));
        Assert.NotEmpty(await registrations.GetAllAsync(requests[0]));
        Assert.Contains("'approval'", Assert.Single(log.Messages, static message => message.Contains("trigger", StringComparison.Ordinal) && message.Contains("has not returned", StringComparison.Ordinal)), StringComparison.Ordinal);

        await executor.ExecuteAsync(flowId).WaitAsync(Guard);
        Assert.Equal(FlowRunStatus.Succeeded, (await world.LedgerAsync(flowId)).Status);
        hangs.SetResult(); // and what is left of the first attempt changes nothing any more
        var channel = host.GetRequiredService<InMemoryAsyncResponseChannel>();
        await Eventually(() => channel.CountActiveSubscribersAsync(requests[0]).GetAwaiter().GetResult() == 0);
        Assert.Empty(await registrations.GetAllAsync(requests[0]));
        Assert.Equal((FlowRunStatus.Succeeded, 1), ((await world.LedgerAsync(flowId)).Status, requests.Count));
    }

    /// <summary>The same with a timer, whether it waits in process or would suspend the run.</summary>
    [Theory]
    [InlineData(5, false)]
    [InlineData(3600, false)]
    [InlineData(3600, true)]
    public async Task AFlowThatDoesNotWaitForItsTimer_EndsWithoutIt(int seconds, bool delayedDelivery)
    {
        await using var run = await Run.StartAsync("r70-left-timer", transport: delayedDelivery ? new RecordingDelayedTransport() : new RecordingTransport());
        var flow = await run.NextExecutionAsync();
        run.Store.HoldNextWriteWith = static ledger => ledger.Steps?.ContainsKey("nap") == true;
        var nap = flow.DelayAsync("nap", TimeSpan.FromSeconds(seconds));
        Assert.False(nap.IsCompleted);

        var ending = flow.FlushProgressAsync();
        run.Store.ReleaseHeldWrite();
        await ending.WaitAsync(Guard);

        Assert.False(flow.IsSuspended, "the run sleeps on, although the flow has returned");
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => nap.WaitAsync(Guard));
        await flow.SetValueAsync("goes on", true);
    }

    /// <summary>
    /// The same where the flow throws once the time is up. An attempt that is to be repeated leaves its registration for
    /// the answer, which the next execution waits for again.
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AFlowThatThrows_LeavesNoWaiterBehind(bool forGood)
    {
        Exception thrown = forGood ? new DurableFlowFailedException("nobody was there") : new TimeoutException("nobody was there");
        await using var run = await Run.StartAsync("r70-throws-waiting");
        var flow = await run.NextExecutionAsync();

        var ended = await Record.ExceptionAsync(() => flow.RunAsync(() =>
        {
            _ = flow.AwaitStepAsync<OperationResult>("approval", _ => Task.CompletedTask);
            throw thrown;
        }).WaitAsync(Guard));

        Assert.Same(thrown, ended);
        Assert.Equal(forGood ? "deleted" : "kept", run.Channel.Last<OperationResult>().Registration);
        Assert.False((await run.PersistedAsync()).Steps!["approval"].Faulted);
        Assert.Contains("has ended", (await Assert.ThrowsAsync<DurableFlowLeaseLostException>(() => flow.StepAsync("late", () => Task.CompletedTask))).Message, StringComparison.Ordinal);
    }

    /// <summary>A step that is at work when the flow throws is waited for, too: the next delivery finds it done.</summary>
    [Fact]
    public async Task AFlowThatThrowsWhileAStepIsRunning_KeepsWhatTheStepHasDone()
    {
        await using var run = await Run.StartAsync("r70-throws-working");
        var flow = await run.NextExecutionAsync();
        var mayShip = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var thrown = new InvalidOperationException("the flow has a bug");

        var running = flow.RunAsync(() =>
        {
            _ = flow.StepAsync("ship", () => mayShip.Task);
            throw thrown;
        });
        Assert.False(running.IsCompleted, "the attempt is over, and the parcel is still being shipped");
        mayShip.SetResult();

        Assert.Same(thrown, await Record.ExceptionAsync(() => running.WaitAsync(Guard)));
        Assert.True(await run.IsCompletedAsync("ship"));
    }

    /// <summary>What a flow has left running may go on for as long as its steps do, and starts no other after a wait was given up.</summary>
    [Fact]
    public async Task WhatAFlowHasLeftRunning_EndsWithItsFirstWait()
    {
        await using var run = await Run.StartAsync("r70-left-chain");
        var flow = await run.NextExecutionAsync();
        var afterwards = "nothing";
        Task? left = null;

        await flow.RunAsync(() =>
        {
            left = RestAsync();
            return Task.CompletedTask;
        });
        await flow.FlushProgressAsync().WaitAsync(Guard);

        await Assert.ThrowsAsync<DurableFlowLeaseLostException>(() => left!.WaitAsync(Guard));
        Assert.Equal("nothing", afterwards);
        Assert.True(await run.IsCompletedAsync("first"));

        async Task RestAsync()
        {
            await flow.StepAsync("first", async () => await Task.Yield());
            try
            {
                await flow.AwaitStepAsync<OperationResult>("approval", _ => Task.CompletedTask);
            }
            catch (OperationCanceledException)
            {
                await flow.StepAsync("second", () =>
                {
                    afterwards = "a step ran";
                    return Task.CompletedTask;
                });
            }
        }
    }

    /// <summary>A child flow whose call was not awaited is started all the same, and the run waits for it, suspended.</summary>
    [Fact]
    public async Task AChildFlowThatIsNotAwaited_IsStarted()
    {
        var world = new World(new FlowScript(flow =>
        {
            _ = flow.AwaitChildFlowAsync<ParkNoopFlow, ParkInput>("audit", new ParkInput(1));
            return Task.CompletedTask;
        }));
        await using var host = world.BuildHost();
        await world.CreateLedgerAsync("r70-left-child");
        world.Store.HoldNextWriteWith = static ledger => ledger.Steps?.ContainsKey("audit") == true;

        var delivery = host.GetRequiredService<IDurableFlowExecutor>().ExecuteAsync("r70-left-child");
        world.Store.ReleaseHeldWrite();
        await delivery.WaitAsync(Guard);

        Assert.Equal(FlowRunStatus.Running, (await world.LedgerAsync("r70-left-child")).Status);
        Assert.Equal("r70-left-child:audit", Assert.Single(world.Broker.Jobs).Call.Params![0]!.Value);
    }

    /// <summary>
    /// The broker takes a delivery back that is held for longer than its limit. That is worth a warning for a step that
    /// may wait for days, unless the transport replaces such a delivery in time.
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AWaitBeyondTheBrokersLimit_IsWarnedAbout_UnlessTheTransportSeesToIt(bool seesToIt)
    {
        await using var run = await Run.StartAsync("r70-long-wait", transport: new CeilingTransportThatLooksAfterFlows(seesToIt));
        var flow = await run.NextExecutionAsync();

        _ = flow.AwaitStepAsync<OperationResult>("approval", _ => Task.CompletedTask, timeout: TimeSpan.FromDays(3));

        Assert.Equal(seesToIt ? 0 : 1, run.Log.Messages.Count(static message => message.Contains("waits in process for up to", StringComparison.Ordinal)));
    }

    private sealed class CeilingTransportThatLooksAfterFlows(bool looksAfterThem) : RecordingTransport, IWorkerTransportInFlightLimit, ILooksAfterWaitingFlows
    {
        public TimeSpan? MaxInFlightDuration => TimeSpan.FromMinutes(15);

        public bool LooksAfterWaitingFlows => looksAfterThem;
    }

    // ---------------------------------------------------------------------------------------------
    // The host stops, and the caller's token with it.

    /// <summary>
    /// Flow code passes <c>ApplicationStopping</c> along, as it should. A step that has not begun by then is handed
    /// back, which costs the run nothing: a plain cancellation reads as a failed attempt, at every deploy.
    /// </summary>
    [Theory]
    [InlineData("local")]
    [InlineData("typed")]
    [InlineData("child")]
    [InlineData("value")]
    [InlineData("progress")]
    [InlineData("timer")]
    [InlineData("awaited")]
    public async Task ACallGivenTheHostsStoppingToken_IsHandedBack(string kind)
    {
        using var host = new StoppingHost();
        await using var run = await Run.StartAsync("r70-stopping-token");
        var flow = await run.NextExecutionAsync(host.ApplicationStopping);
        host.StopApplication();
        var ran = false;

        var outcome = await Record.ExceptionAsync(() => kind switch
        {
            "value" => flow.SetValueAsync("key", 1, host.ApplicationStopping),
            "progress" => flow.ReportProgressAsync("working", host.ApplicationStopping),
            _ => StartAStepAsync(flow, kind, "work", () => ran = true, host.ApplicationStopping)
        });

        Assert.False(ran);
        var interrupted = Assert.IsType<DurableFlowInterruptedException>(outcome);
        // Sticky, like every interruption.
        Assert.Same(interrupted, await Record.ExceptionAsync(() => flow.SetValueAsync("other", 1)));
        Assert.Same(interrupted, await Record.ExceptionAsync(flow.FlushProgressAsync));
        Assert.Equal(0, (await run.PersistedAsync()).Revision);
    }

    /// <summary>
    /// The body has done its work, and goes on without the report that the stop of the host has refused. That work is
    /// not to be repeated, so the step is completed, and the next call hands the delivery back.
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AStepThatWentOnWithoutItsReport_IsCompleted(bool typed)
    {
        using var host = new StoppingHost();
        await using var run = await Run.StartAsync("r70-report-at-stop");
        var flow = await run.NextExecutionAsync(host.ApplicationStopping);

        if (typed)
            Assert.Equal(7, await flow.StepAsync<int>("ship", ShipAsync, host.ApplicationStopping));
        else
            await flow.StepAsync("ship", () => (Task)ShipAsync(), host.ApplicationStopping);

        Assert.True(await run.IsCompletedAsync("ship"), "the next process ships the parcel a second time");
        Assert.IsType<DurableFlowInterruptedException>(await Record.ExceptionAsync(() => flow.StepAsync("mail", () => Task.CompletedTask)));
        Assert.IsType<DurableFlowInterruptedException>(await Record.ExceptionAsync(flow.FlushProgressAsync));

        async Task<int> ShipAsync()
        {
            host.StopApplication();
            foreach (var write in new[] { () => flow.ReportProgressAsync("shipped", host.ApplicationStopping), () => flow.SetValueAsync("shipped", true, host.ApplicationStopping) })
                Assert.IsType<DurableFlowInterruptedException>(await Record.ExceptionAsync(write));
            return 7;
        }
    }

    /// <summary>
    /// The stop reaches the body, or the trigger, through the same token. What the call under way makes of it
    /// differs by library: SqlClient reports a cancelled command as an error of its own.
    /// </summary>
    [Theory]
    [InlineData("local", false)]
    [InlineData("typed", false)]
    [InlineData("typed", true)]
    [InlineData("trigger", false)]
    [InlineData("trigger", true)]
    public async Task ABodyCancelledByTheHostsStop_IsHandedBack(string kind, bool reportedAsAnError)
    {
        using var host = new StoppingHost();
        await using var run = await Run.StartAsync("r70-cancelled-body");
        var flow = await run.NextExecutionAsync(host.ApplicationStopping);
        var token = host.ApplicationStopping;

        async Task<int> WorkAsync()
        {
            var cancelled = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            await using var registration = token.Register(cancelled.SetResult);
            await cancelled.Task;
            throw reportedAsAnError ? new InvalidOperationException("Operation cancelled by user.") : new OperationCanceledException(token);
        }

        Task working = kind switch
        {
            "local" => flow.StepAsync("work", async () => { await WorkAsync(); }, token),
            "typed" => flow.StepAsync<int>("work", WorkAsync, token),
            _ => flow.AwaitStepAsync<OperationResult>("work", _ => WorkAsync(), cancellationToken: token)
        };
        Assert.False(working.IsCompleted);
        host.StopApplication();

        Assert.IsType<DurableFlowInterruptedException>(await Record.ExceptionAsync(() => working.WaitAsync(Guard)));
        Assert.False(await run.IsCompletedAsync("work"));
        // Nothing says that the request went out, so the next execution sends it.
        if (kind == "trigger")
            Assert.True((await run.PersistedAsync()).Steps!["work"].Faulted);
    }

    /// <summary>The stop cancels a value on its way into the store. Whether it landed is settled by the next execution's read.</summary>
    [Fact]
    public async Task AWriteCancelledByTheHostsStop_IsHandedBack()
    {
        using var host = new StoppingHost();
        await using var run = await Run.StartAsync("r70-cancelled-write");
        var flow = await run.NextExecutionAsync(host.ApplicationStopping);
        run.Store.HoldNextWriteWith = static _ => true;

        var writing = flow.SetValueAsync("key", 1, host.ApplicationStopping);
        Assert.False(writing.IsCompleted);
        host.StopApplication();

        Assert.IsType<DurableFlowInterruptedException>(await Record.ExceptionAsync(() => writing.WaitAsync(Guard)));
    }

    /// <summary>
    /// The caller's own token says "stop this call", and nothing about the host. And a body that has decided the
    /// run while the host was stopping has decided it.
    /// </summary>
    [Theory]
    [InlineData("the caller cancels")]
    [InlineData("the body decides")]
    public async Task WhatIsNotTheHostsStop_IsNotHandedBack(string what)
    {
        using var host = new StoppingHost();
        using var caller = new CancellationTokenSource();
        await using var run = await Run.StartAsync("r70-not-the-stop");
        var flow = await run.NextExecutionAsync(host.ApplicationStopping);

        if (what == "the caller cancels")
        {
            await caller.CancelAsync();
            var cancelled = await Record.ExceptionAsync(() => flow.StepAsync("work", () => Task.CompletedTask, caller.Token));
            Assert.IsAssignableFrom<OperationCanceledException>(cancelled);
            Assert.IsNotType<DurableFlowInterruptedException>(cancelled);
            await flow.StepAsync("work", () => Task.CompletedTask);
            return;
        }

        var verdict = new DurableFlowFailedException("card declined");
        Assert.Same(verdict, await Record.ExceptionAsync(() => flow.StepAsync("work", () =>
        {
            host.StopApplication();
            throw verdict;
        }, host.ApplicationStopping)));
        Assert.Null(flow.Interruption);
    }

    // ---------------------------------------------------------------------------------------------
    // Support.

    private static OperationResult Answer(string message) => new() { Status = OperationStatus.Completed, Message = message };

    private static OperationResult Progress(string message) => new() { Status = OperationStatus.Running, Message = message };

    /// <summary>A step whose request has gone out in an earlier execution.</summary>
    private static Dictionary<string, FlowStepState> Pending(string name) => new()
    {
        [name] = new FlowStepState
        {
            PendingCorrelationId = "cid-in-flight",
            PendingPayloadTypeFullName = typeof(OperationResult).FullName,
            AwaitDeadlineUtc = VirtualTimeProvider.DefaultStartTime.UtcDateTime.AddDays(1)
        }
    };

    private static Task StartAStepAsync(IDurableFlowContext flow, string kind, string name, Action body, CancellationToken token = default)
    {
        Task RunAsync()
        {
            body();
            return Task.CompletedTask;
        }

        return kind switch
        {
            "local" => flow.StepAsync(name, RunAsync, token),
            "typed" => flow.StepAsync(name, async () =>
            {
                await RunAsync();
                return 1;
            }, token),
            "awaited" => flow.AwaitStepAsync<OperationResult>(name, _ => RunAsync(), cancellationToken: token),
            "timer" => flow.DelayAsync(name, TimeSpan.FromDays(3), token),
            "due time" => flow.DelayUntilAsync(name, VirtualTimeProvider.DefaultStartTime, token),
            _ => flow.AwaitChildFlowAsync<ParkNoopFlow, ParkInput>(name, new ParkInput(1), cancellationToken: token)
        };
    }

    private static async Task Eventually(Func<bool> condition)
    {
        using var guard = new CancellationTokenSource(Guard);
        while (!condition())
            await Task.Delay(1, guard.Token);
    }

    /// <summary>
    /// Moves the clock from one short wait of <paramref name="execution"/> to its next, until it has ended. The
    /// leases here are renewed days apart, so a short wait is always the execution's own.
    /// </summary>
    private static async Task DriveAsync(VirtualTimeProvider clock, Task execution)
    {
        var guard = Task.Delay(Guard);
        while (!execution.IsCompleted)
        {
            Assert.False(guard.IsCompleted, $"the execution neither ends nor waits for the clock (next timer: {clock.NextTimerDueAt:O})");
            if (clock.NextTimerDueAt is { } due && due <= clock.GetUtcNow() + TimeSpan.FromSeconds(10))
                clock.AdvanceTo(due);
            else
                await Task.Delay(1);
        }
    }

    /// <summary>One run, whose executions the test starts one after the other, as redeliveries do.</summary>
    private sealed class Run(string flowId, long? maxStateBytes, IWorkerTransport transport, IRecoverableAsyncResponseSubscriber? recoverable) : IAsyncDisposable
    {
        private readonly DurableFlowOptions _options = Options(options => options.ProgressPersistenceInterval = TimeSpan.Zero);
        private ServiceProvider? _services;
        private FlowExecutionLease? _lease;

        public VirtualTimeProvider Clock { get; } = new();

        public ScriptedStore Store { get; private set; } = null!;

        public ScriptedChannel Channel { get; } = new();

        public StepObserver Observer { get; } = new();

        public CollectingLogger Log { get; } = new();

        public static async Task<Run> StartAsync(
            string flowId,
            Action<FlowState>? shape = null,
            long? maxStateBytes = null,
            IWorkerTransport? transport = null,
            IRecoverableAsyncResponseSubscriber? recoverable = null)
        {
            var run = new Run(flowId, maxStateBytes, transport ?? new RecordingTransport(), recoverable);
            await run.CreateLedgerAsync(shape);
            return run;
        }

        private async Task CreateLedgerAsync(Action<FlowState>? shape)
        {
            Store = new ScriptedStore(new InMemoryFlowStateStore(Clock) { MaxStateBytes = maxStateBytes });
            _services = BuildProvider(transport, Clock);
            var ledger = State(flowId);
            shape?.Invoke(ledger);
            Assert.True(await Store.TryCreateAsync(flowId, ledger, TimeSpan.FromDays(14)));
        }

        public async Task<DurableFlowContext> NextExecutionAsync(CancellationToken hostStopping = default)
        {
            if (_lease is not null)
                await _lease.DisposeAsync();
            _lease = await AcquireAsync(Store, flowId, _options, Clock);
            return new DurableFlowContext(
                await PersistedAsync(),
                Store,
                _services!.GetRequiredService<IAsyncResponseBuilder>(),
                new AsyncResponseContextPropagation([]),
                _options,
                Channel,
                recoverable,
                Log,
                _lease,
                Clock,
                [Observer],
                transport,
                hostStopping: hostStopping);
        }

        public async Task<FlowState> PersistedAsync()
            => await Store.Ledgers.LoadAsync(flowId) ?? throw new InvalidOperationException($"The ledger of '{flowId}' is gone.");

        public async Task<bool> IsCompletedAsync(string step)
            => (await PersistedAsync()).Steps?.GetValueOrDefault(step) is { Completed: true };

        public async ValueTask DisposeAsync()
        {
            if (_lease is not null)
                await _lease.DisposeAsync();
            if (_services is not null)
                await _services.DisposeAsync();
        }
    }

    /// <summary>What the flow under test does, given by its test.</summary>
    internal sealed class FlowScript(Func<IDurableFlowContext, Task> body)
    {
        public Task RunAsync(IDurableFlowContext flow) => body(flow);
    }

    internal sealed class ScriptedFlow(FlowScript script) : IDurableFlow<ParkInput>
    {
        public Task ExecuteAsync(IDurableFlowContext flow, ParkInput input) => script.RunAsync(flow);
    }

    /// <summary>The whole engine over the in-memory channel, with a broker that only remembers its jobs.</summary>
    private sealed class World(FlowScript script, long? maxStateBytes = null)
    {
        private ScriptedStore? _store;

        public VirtualTimeProvider Clock { get; } = new();

        public ScriptedStore Store => _store ??= new ScriptedStore(new InMemoryFlowStateStore(Clock) { MaxStateBytes = maxStateBytes });

        public RecordingTransport Broker { get; } = new();

        public StepObserver Observer { get; } = new();

        public ServiceProvider BuildHost(Action<IServiceCollection>? configure = null, Action<AsyncResponseRegistrationBuilder>? register = null)
        {
            var services = new ServiceCollection();
            services.AddSingleton(typeof(ILogger<>), typeof(NullLogger<>));
            services.AddSingleton<TimeProvider>(Clock);
            services.AddSingleton(script);
            var builder = services.AddAsyncResponse()
                .WithInMemoryChannel()
                .WithInMemoryDurableFlows(options =>
                {
                    options.ExecutionLeaseDuration = TimeSpan.FromDays(30);
                    options.ExecutionLeaseRenewInterval = TimeSpan.FromDays(10);
                    options.ProgressPersistenceInterval = TimeSpan.Zero;
                })
                .WithDurableFlow<ScriptedFlow, ParkInput>();
            register?.Invoke(builder);
            services.AddSingleton<IWorkerTransport>(Broker);
            services.AddSingleton<IFlowStateStore>(Store);
            services.AddSingleton<IDurableFlowExecutionObserver>(Observer);
            configure?.Invoke(services);
            return services.BuildServiceProvider();
        }

        public async Task CreateLedgerAsync(string flowId, Type? flow = null, Action<FlowState>? shape = null)
        {
            var ledger = State(flowId);
            ledger.FlowTypeName = (flow ?? typeof(ScriptedFlow)).FullName;
            shape?.Invoke(ledger);
            Assert.True(await Store.TryCreateAsync(flowId, ledger, TimeSpan.FromDays(14)));
        }

        public async Task<FlowState> LedgerAsync(string flowId)
            => await Store.Ledgers.LoadAsync(flowId) ?? throw new InvalidOperationException($"The ledger of '{flowId}' is gone.");
    }

    private sealed class StepObserver : IDurableFlowExecutionObserver
    {
        private readonly List<DurableFlowStepEvent> _completed = [];

        public IReadOnlyList<DurableFlowStepEvent> Completed
        {
            get { lock (_completed) return [.. _completed]; }
        }

        public Action? OnCompleted { get; set; }

        public Func<Task>? OnFinished { get; set; }

        public ValueTask OnStepCompletedAsync(DurableFlowStepEvent step)
        {
            lock (_completed)
                _completed.Add(step);
            OnCompleted?.Invoke();
            return default;
        }

        public async ValueTask OnRunFinishedAsync(DurableFlowRunEvent run)
        {
            if (OnFinished is { } then)
                await then();
        }
    }

    /// <summary>The in-memory store, one call of which fails, or waits, when the test says so.</summary>
    private sealed class ScriptedStore(InMemoryFlowStateStore inner) : DelegatingFlowStateStore(inner)
    {
        private readonly TaskCompletionSource _released = new(TaskCreationOptions.RunContinuationsAsynchronously);

        /// <summary>What is really stored.</summary>
        public InMemoryFlowStateStore Ledgers => inner;

        public string? FailNextLoadOf { get; set; }

        /// <summary>The next write under a lease fails, and nothing is written. No outage, which would be repeated: this costs the lease.</summary>
        public bool FailNextFencedWrite { get; set; }

        /// <summary>The next write under a lease lands, and its reply is lost once this has run.</summary>
        public Action? LoseNextFencedReplyAfter { get; set; }

        /// <summary>The next write that this is true for waits until it is released.</summary>
        public Func<FlowState, bool>? HoldNextWriteWith { get; set; }

        public void ReleaseHeldWrite() => _released.SetResult();

        public override Task<FlowState?> LoadAsync(string flowId, CancellationToken cancellationToken = default)
        {
            if (FailNextLoadOf != flowId)
                return base.LoadAsync(flowId, cancellationToken);

            FailNextLoadOf = null;
            return Task.FromException<FlowState?>(new TimeoutException("the flow store does not answer"));
        }

        public override async Task<bool> TryUpdateAsync(string flowId, FlowState state, long expectedRevision, TimeSpan ttl, string? leaseId = null, CancellationToken cancellationToken = default)
        {
            if (HoldNextWriteWith?.Invoke(state) == true)
            {
                HoldNextWriteWith = null;
                await _released.Task.WaitAsync(cancellationToken);
            }

            if (leaseId is not null && FailNextFencedWrite)
            {
                FailNextFencedWrite = false;
                throw new InvalidOperationException("the flow store refuses the write");
            }

            var written = await base.TryUpdateAsync(flowId, state, expectedRevision, ttl, leaseId, cancellationToken);
            if (leaseId is not null && LoseNextFencedReplyAfter is { } then)
            {
                LoseNextFencedReplyAfter = null;
                then();
                throw new TimeoutException("the flow store does not answer");
            }

            return written;
        }
    }

    /// <summary>A channel whose waits the test settles by hand.</summary>
    private sealed class ScriptedChannel : IAsyncResponseSubscriber
    {
        private object? _last;

        public List<string> CorrelationIds { get; } = [];

        public Exception? FailNextWith { get; set; }

        /// <summary>The message that the predicate of the next wait still has in hand when that wait is ended.</summary>
        public object? InHandAtTheEnd { get; set; }

        public ScriptedWait<T> Last<T>() where T : IAsyncResponsePayload
            => (ScriptedWait<T>)(_last ?? throw new InvalidOperationException("Nothing waits for a response."));

        public Task<IAsyncResponseWaiter<T>> CreateResponseWaiter<T>(string correlationId, Func<T, ValueTask<bool>>? completionPredicate = null, TimeSpan? timeout = null)
            where T : IAsyncResponsePayload
        {
            if (FailNextWith is { } failure)
            {
                FailNextWith = null;
                return Task.FromException<IAsyncResponseWaiter<T>>(failure);
            }

            CorrelationIds.Add(correlationId);
            var wait = new ScriptedWait<T>(completionPredicate, InHandAtTheEnd);
            _last = wait;
            return Task.FromResult<IAsyncResponseWaiter<T>>(wait);
        }
    }

    /// <summary>
    /// One wait, as on the channels: its predicate runs in the execution context of the registration, and fails the
    /// wait when it throws. What is in hand when the wait ends is judged first.
    /// </summary>
    private sealed class ScriptedWait<T>(Func<T, ValueTask<bool>>? until, object? inHand) : IAsyncResponseWaiter<T>, IRecoveryRetainingWaiter
        where T : IAsyncResponsePayload
    {
        private readonly TaskCompletionSource<T> _response = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private readonly ExecutionContext _registeredIn = ExecutionContext.Capture()!;

        public Task<T> ResponseTask => _response.Task;

        /// <summary>What became of the wait's recovery registration. The first to end the wait decides.</summary>
        public string? Registration { get; private set; }

        public bool Judged { get; private set; }

        public Task<bool> JudgeAsync(T message)
        {
            var judging = Task.FromResult(false);
            ExecutionContext.Run(_registeredIn, _ => judging = until!(message).AsTask(), null);
            return judging;
        }

        public void Respond(T response) => _response.TrySetResult(response);

        public void Fail(Exception failure) => _response.TrySetException(failure);

        public ValueTask DisposeAsync() => EndAsync("deleted");

        public ValueTask DisposeKeepingRecoveryAsync() => EndAsync("kept");

        private async ValueTask EndAsync(string registration)
        {
            if (Registration is not null)
                return;

            Registration = registration;
            if (inHand is T message)
            {
                Judged = true;
                try
                {
                    if (await JudgeAsync(message))
                        _response.TrySetResult(message);
                }
                catch (Exception ex)
                {
                    _response.TrySetException(ex);
                }
            }

            _response.TrySetCanceled();
        }
    }

    /// <summary>The in-memory channel, whose first registration fails as during a fail-over.</summary>
    private sealed class BlippingChannel(InMemoryAsyncResponseChannel inner, Exception outage) : IRecoverableAsyncResponseSubscriber
    {
        private int _blips = 1;

        public Task<IAsyncResponseWaiter<T>> CreateResponseWaiter<T>(string correlationId, Func<T, ValueTask<bool>>? completionPredicate = null, TimeSpan? timeout = null)
            where T : IAsyncResponsePayload
            => Interlocked.Exchange(ref _blips, 0) == 1
                ? Task.FromException<IAsyncResponseWaiter<T>>(outage)
                : inner.CreateResponseWaiter(correlationId, completionPredicate, timeout);

        public Task<IAsyncResponseWaiter<T>> CreateRecoverableResponseWaiter<T>(
            string correlationId,
            ReflectionCallDto? resumeCallback = null,
            ReflectionCallDto? failureCallback = null,
            Func<T, ValueTask<bool>>? completionPredicate = null,
            TimeSpan? timeout = null) where T : IAsyncResponsePayload
            => Interlocked.Exchange(ref _blips, 0) == 1
                ? Task.FromException<IAsyncResponseWaiter<T>>(outage)
                : inner.CreateRecoverableResponseWaiter(correlationId, resumeCallback, failureCallback, completionPredicate, timeout);
    }

    /// <summary>A payload that leaves open what a response means that arrives after its waiter is gone.</summary>
    public sealed class SaysNothing : IAsyncResponsePayload;

    public sealed record Order(int Id);

    /// <summary>What the documented order flow calls. The first charge fails, and the ones after it would not.</summary>
    internal sealed class Shop
    {
        private int _charges;
        private int _refunds;
        private int _shipments;

        public int Charges => Volatile.Read(ref _charges);

        public int Refunds => Volatile.Read(ref _refunds);

        public int Shipments => Volatile.Read(ref _shipments);

        public Task ChargeAsync(Order order, CancellationToken token)
            => Interlocked.Increment(ref _charges) == 1 ? throw new HttpRequestException("connection reset") : Task.CompletedTask;

        public Task RefundAsync(Order order)
        {
            Interlocked.Increment(ref _refunds);
            return Task.CompletedTask;
        }

        public Task ShipAsync(Order order, CancellationToken token)
        {
            Interlocked.Increment(ref _shipments);
            return Task.CompletedTask;
        }
    }

    internal sealed class OrderFlow(Shop shop) : IDurableFlow<Order>
    {
        private readonly Shop _payments = shop;
        private readonly Shop _shipping = shop;

        public async Task ExecuteAsync(IDurableFlowContext flow, Order input)
        {
            var (order, token) = (input, CancellationToken.None);

            // Sample: compensation
            // The decision, asked for first: every replay starts from the top, and a step that threw has
            // left nothing behind.
            var failure = flow.GetValue<string>("charge-failed");
            if (failure is null)
            {
                try
                {
                    await flow.StepAsync("charge", () => _payments.ChargeAsync(order, token), token);
                }
                catch (Exception ex) when (ex is not (DurableFlowInterruptedException or DurableFlowLeaseLostException)
                    && !token.IsCancellationRequested)
                {
                    failure = ex.Message;
                    await flow.SetValueAsync("charge-failed", failure);   // stored before anything is undone
                }
            }

            if (failure is not null)
            {
                await flow.AwaitChildFlowAsync<RefundFlow, Order>("refund", order);
                throw new DurableFlowFailedException($"Charge failed and was refunded: {failure}");
            }

            await flow.StepAsync("ship", () => _shipping.ShipAsync(order, token), token);
            // Sample ends
        }
    }

    internal sealed class RefundFlow(Shop shop) : IDurableFlow<Order>
    {
        public Task ExecuteAsync(IDurableFlowContext flow, Order input) => flow.StepAsync("refund", () => shop.RefundAsync(input));
    }

    public enum DagRunState
    {
        Queued,
        Running,
        Succeeded
    }

    public sealed class DagRunResult : IAsyncResponsePayload
    {
        public DagRunState State { get; set; }

        public RecoveryAction OnRecovery() => State is DagRunState.Succeeded ? RecoveryAction.Resume : RecoveryAction.KeepWaiting;
    }

    internal sealed class Dags(HttpClient http)
    {
        public Task TriggerLineageAsync(string correlationId, CancellationToken token)
            => http.GetAsync(new Uri($"http://dags.invalid/lineage?id={correlationId}"), token);
    }

    internal sealed class PipelineFlow(Dags dags) : IDurableFlow<ParkInput>
    {
        private readonly Dags _dags = dags;

        public async Task ExecuteAsync(IDurableFlowContext flow, ParkInput input)
        {
            var token = CancellationToken.None;

            // Sample: best effort
            // The failure, asked for first: a step that threw has left nothing behind, and every replay would
            // send the request, and wait for its time-out, once more.
            if (flow.GetValue<string>("lineage-failed") is null)
            {
                try
                {
                    await flow.AwaitStepAsync<DagRunResult>("run-lineage",
                        trigger: cid => _dags.TriggerLineageAsync(cid, token),
                        until: r => r.State is not DagRunState.Queued and not DagRunState.Running,
                        timeout: TimeSpan.FromMinutes(30),
                        cancellationToken: token);
                }
                catch (Exception ex) when (ex is not (DurableFlowInterruptedException or DurableFlowLeaseLostException)
                    && !token.IsCancellationRequested)
                {
                    await flow.SetValueAsync("lineage-failed", ex.Message);
                    await flow.ReportProgressAsync($"lineage failed ({ex.Message}); continuing");
                }
            }
            // Sample ends

            await flow.StepAsync("publish", () => Task.CompletedTask);
        }
    }

    /// <summary>Accepts the request and never answers.</summary>
    private sealed class SilentServer : HttpMessageHandler
    {
        protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            await Task.Delay(Timeout.Infinite, cancellationToken);
            throw new InvalidOperationException("Unreachable.");
        }
    }

    private sealed class RefusingServer : HttpMessageHandler
    {
        protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
            => Task.FromException<HttpResponseMessage>(new HttpRequestException("connection refused"));
    }
}
