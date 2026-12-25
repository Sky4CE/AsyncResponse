using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Moq;
using Xunit;

namespace AsyncResponse.Tests;

/// <summary>
/// The fluent builder's safety guarantees: subscribe-before-trigger ordering, waiter teardown on
/// a failing trigger, and worker enqueueing with the ambient async-response context.
/// </summary>
public class AsyncResponseBuilderTests
{
    private readonly Mock<IAsyncResponseSubscriber> _subscriber = new();
    private readonly Mock<IRecoverableAsyncResponseSubscriber> _recoverableSubscriber = new();
    private readonly Mock<IAsyncResponseWaiter<OperationResult>> _waiter = new();

    public AsyncResponseBuilderTests()
    {
        _waiter.SetupGet(w => w.ResponseTask)
            .Returns(Task.FromResult(new OperationResult { Status = OperationStatus.Completed }));
        _subscriber
            .Setup(s => s.CreateResponseWaiter<OperationResult>(
                It.IsAny<string>(),
                It.IsAny<Func<OperationResult, ValueTask<bool>>?>(),
                It.IsAny<TimeSpan?>()))
            .ReturnsAsync(_waiter.Object);
        _recoverableSubscriber
            .Setup(s => s.CreateRecoverableResponseWaiter<OperationResult>(
                It.IsAny<string>(),
                It.IsAny<ReflectionCallDto?>(),
                It.IsAny<ReflectionCallDto?>(),
                It.IsAny<Func<OperationResult, ValueTask<bool>>?>(),
                It.IsAny<TimeSpan?>()))
            .ReturnsAsync(_waiter.Object);
    }

    [Theory]
    // Longer than the correlation_id column every relational channel declares: accepted here, it
    // would truncate or fail at the FIRST database write, halfway through a conversation.
    [InlineData(401, ' ', "portable maximum is 400")]
    // Surrounding spaces: SQL Server pads the shorter operand of an equality comparison — binary
    // collations included — so "abc " and "abc" are one key to the database while the library
    // compares them ordinally and would route their responses to different waiters.
    [InlineData(0, ' ', "begins or ends with a space")]
    public void For_WithACorrelationIdTheDatabaseCannotKeepDistinct_IsRejected(int repeat, char character, string expected)
    {
        var correlationId = repeat > 0 ? new string('c', repeat) : $"corr-a{character}";

        var ex = Assert.Throws<ArgumentException>(
            () => new AsyncResponseBuilder(_subscriber.Object).For<OperationResult>(correlationId));
        Assert.Contains(expected, ex.Message, StringComparison.Ordinal);
    }

    [Fact]
    public void For_AcceptsACorrelationIdAtTheLengthCapExactly()
        => new AsyncResponseBuilder(_subscriber.Object)
            .For<OperationResult>(new string('c', AsyncResponseChannelOptions.MaxCorrelationIdLength));

    [Theory]
    // A lone high surrogate, a lone low surrogate, and a high surrogate followed by an ordinary
    // character — the three ways a .NET string can hold ill-formed UTF-16. Passed as a SHAPE and
    // built below, never as inline data: xUnit serializes theory arguments, and that round trip
    // substitutes U+FFFD for an unpaired surrogate, so the test would silently receive a
    // well-formed string and prove nothing.
    [InlineData("high")]
    [InlineData("low")]
    [InlineData("high-then-char")]
    public void For_WithAnIllFormedUtf16CorrelationId_IsRejected(string shape)
    {
        var correlationId = "corr-" + shape switch
        {
            "high" => "\ud800",
            "low" => "\udc00",
            _ => "\ud800x"
        };

        // Not merely invalid — COLLIDING. Every UTF-8 encoder in the framework substitutes U+FFFD
        // for an unpaired surrogate instead of failing, so this id and the same id with a literal
        // U+FFFD encode to identical bytes: one NATS subject, one recovery key, one stored value,
        // for two conversations the engine treats as different. That is the exact failure mode the
        // ordinal-identity contract exists to prevent, arriving through the encoder instead of
        // through a collation.
        var ex = Assert.Throws<ArgumentException>(
            () => new AsyncResponseBuilder(_subscriber.Object).For<OperationResult>(correlationId));
        Assert.Contains("unpaired surrogate", ex.Message, StringComparison.Ordinal);
    }

    [Fact]
    public void For_AcceptsAWellFormedSurrogatePair()
        // The false-positive guard: a real supplementary character is two code units and must pass.
        => new AsyncResponseBuilder(_subscriber.Object).For<OperationResult>("corr-\U0001F600-ok");

    [Fact]
    public async Task WaitAsync_TriggerRunsAfterSubscription()
    {
        var callOrder = new List<string>();
        _subscriber
            .Setup(s => s.CreateResponseWaiter<OperationResult>(
                It.IsAny<string>(), It.IsAny<Func<OperationResult, ValueTask<bool>>?>(), It.IsAny<TimeSpan?>()))
            .Callback(() => callOrder.Add("subscribe"))
            .ReturnsAsync(_waiter.Object);

        var result = await new AsyncResponseBuilder(_subscriber.Object)
            .For<OperationResult>()
            .WaitAsync(_ =>
            {
                callOrder.Add("trigger");
                return Task.CompletedTask;
            });

        Assert.Equal(["subscribe", "trigger"], callOrder);
        Assert.Equal(OperationStatus.Completed, result.Status);
    }

    [Fact]
    public async Task WaitAsync_WhenTriggerThrows_DisposesWaiterAndPropagates()
    {
        // No response has come, and the disposal cancels the wait for it.
        var response = new TaskCompletionSource<OperationResult>();
        _waiter.SetupGet(w => w.ResponseTask).Returns(response.Task);
        _waiter.Setup(w => w.DisposeAsync()).Callback(() => response.TrySetCanceled()).Returns(ValueTask.CompletedTask);
        var builder = new AsyncResponseBuilder(_subscriber.Object).For<OperationResult>();

        await Assert.ThrowsAsync<InvalidOperationException>(() =>
            builder.WaitAsync(_ => throw new InvalidOperationException("send failed")));

        // The operation never started: subscription and recovery state must be torn down.
        _waiter.Verify(w => w.DisposeAsync(), Times.Once);
    }

    [Fact]
    public async Task WaitAsync_WithAnUnresolvableReplyTarget_ThrowsBeforeCreatingTheWaiter()
    {
        // Regression: the reply target was resolved AFTER the waiter was created, so on the
        // recoverable builder a missing provider (or a bad target name) subscribed and persisted a
        // recovery row, then threw and tore both down — durable writes on every failed call.
        var noProvider = new RecoverableAsyncResponseBuilder(_recoverableSubscriber.Object).For<OperationResult>();
        var ex = await Assert.ThrowsAsync<InvalidOperationException>(() =>
            noProvider.WithReplyTarget().WaitAsync(_ => Task.CompletedTask));
        Assert.Contains("reply target provider", ex.Message, StringComparison.Ordinal);

        var provider = new Mock<IAsyncResponseReplyTargetProvider>();
        provider.Setup(p => p.GetReplyTarget("missing")).Throws(new KeyNotFoundException("no reply target named 'missing'"));
        var badName = new RecoverableAsyncResponseBuilder(_recoverableSubscriber.Object, replyTargetProvider: provider.Object)
            .For<OperationResult>("corr-bad-target");
        await Assert.ThrowsAsync<KeyNotFoundException>(() =>
            badName.WithReplyTarget("missing").WaitAsync());

        _recoverableSubscriber.Verify(
            s => s.CreateRecoverableResponseWaiter<OperationResult>(
                It.IsAny<string>(),
                It.IsAny<ReflectionCallDto?>(),
                It.IsAny<ReflectionCallDto?>(),
                It.IsAny<Func<OperationResult, ValueTask<bool>>?>(),
                It.IsAny<TimeSpan?>()),
            Times.Never);
    }

    [Fact]
    public async Task AttachedWaitAsync_IsWaitOnly()
    {
        // For<T>(correlationId) attaches to an operation started elsewhere; its terminal takes
        // no trigger — a double-send is not expressible.
        var result = await new AsyncResponseBuilder(_subscriber.Object)
            .For<OperationResult>("corr-1")
            .WaitAsync();

        Assert.Equal(OperationStatus.Completed, result.Status);
        _waiter.Verify(w => w.DisposeAsync(), Times.Once);
    }

    [Fact]
    public async Task WaitAsync_RejectsBuilderReuse()
    {
        var builder = new AsyncResponseBuilder(_subscriber.Object)
            .For<OperationResult>("corr-1");

        await builder.WaitAsync();

        var ex = await Assert.ThrowsAsync<InvalidOperationException>(builder.WaitAsync);

        Assert.Contains("single-use", ex.Message);
    }

    [Fact]
    public async Task For_WithoutCorrelationId_GeneratesOneAndSharesItWithAmbientContextAndTrigger()
    {
        string? ambientInsideTrigger = null;
        string? subscribedWith = null;
        _subscriber
            .Setup(s => s.CreateResponseWaiter<OperationResult>(
                It.IsAny<string>(), It.IsAny<Func<OperationResult, ValueTask<bool>>?>(), It.IsAny<TimeSpan?>()))
            .Callback<string, Func<OperationResult, ValueTask<bool>>?, TimeSpan?>(
                (correlationId, _, _) => subscribedWith = correlationId)
            .ReturnsAsync(_waiter.Object);

        string? triggeredWith = null;
        await new AsyncResponseBuilder(_subscriber.Object)
            .For<OperationResult>()
            .WaitAsync(context =>
            {
                triggeredWith = context.CorrelationId;
                ambientInsideTrigger = AsyncResponseContext.CorrelationId;
                return Task.CompletedTask;
            });

        Assert.False(string.IsNullOrWhiteSpace(subscribedWith));
        Assert.Equal(subscribedWith, triggeredWith);
        // The generated id is ambient inside the trigger, so outgoing requests built from context
        // still correlate — and only there (round 65): the caller's own ambient id is untouched.
        Assert.Equal(subscribedWith, ambientInsideTrigger);
        Assert.Null(AsyncResponseContext.CorrelationId);
    }

    [Fact]
    public async Task WaitAsync_WithReplyTarget_PassesRequestContextAndScopesAmbientValues()
    {
        var replyTarget = new AsyncResponseReplyTarget
        {
            Name = "default",
            Transport = "test",
            Address = "test://reply"
        };
        var provider = new Mock<IAsyncResponseReplyTargetProvider>();
        provider.Setup(p => p.GetReplyTarget(null)).Returns(replyTarget);

        string? subscribedWith = null;
        _subscriber
            .Setup(s => s.CreateResponseWaiter<OperationResult>(
                It.IsAny<string>(), It.IsAny<Func<OperationResult, ValueTask<bool>>?>(), It.IsAny<TimeSpan?>()))
            .Callback<string, Func<OperationResult, ValueTask<bool>>?, TimeSpan?>(
                (correlationId, _, _) => subscribedWith = correlationId)
            .ReturnsAsync(_waiter.Object);

        AsyncResponseRequestContext? observed = null;
        AsyncResponseReplyTarget? ambientInTrigger = null;
        await new AsyncResponseBuilder(_subscriber.Object, null, provider.Object)
            .For<OperationResult>()
            .WithReplyTarget()
            .WaitAsync(context =>
            {
                observed = context;
                ambientInTrigger = AsyncResponseContext.ReplyTarget;
                return Task.CompletedTask;
            });

        Assert.NotNull(observed);
        Assert.Equal(subscribedWith, observed!.CorrelationId);
        Assert.Same(replyTarget, observed.ReplyTarget);
        Assert.Same(replyTarget, ambientInTrigger);
        Assert.Null(AsyncResponseContext.ReplyTarget);
    }

    [Fact]
    public async Task WaitAsync_WithNamedReplyTarget_ResolvesNamedProviderTarget()
    {
        var replyTarget = new AsyncResponseReplyTarget
        {
            Name = "regional-us",
            Transport = "test",
            Address = "test://regional-us"
        };
        var provider = new Mock<IAsyncResponseReplyTargetProvider>();
        provider.Setup(p => p.GetReplyTarget("regional-us")).Returns(replyTarget);

        AsyncResponseRequestContext? observed = null;
        await new AsyncResponseBuilder(_subscriber.Object, null, provider.Object)
            .For<OperationResult>()
            .WithReplyTarget("regional-us")
            .WaitAsync(context =>
            {
                observed = context;
                return Task.CompletedTask;
            });

        Assert.Same(replyTarget, observed!.ReplyTarget);
    }

    [Fact]
    public async Task ExpressionCallbacks_AreRegisteredAsReflectionCalls()
    {
        ReflectionCallDto? resume = null;
        ReflectionCallDto? failure = null;
        _recoverableSubscriber
            .Setup(s => s.CreateRecoverableResponseWaiter<OperationResult>(
                "corr-1", It.IsAny<ReflectionCallDto?>(), It.IsAny<ReflectionCallDto?>(),
                It.IsAny<Func<OperationResult, ValueTask<bool>>?>(), It.IsAny<TimeSpan?>()))
            .Callback<string, ReflectionCallDto?, ReflectionCallDto?, Func<OperationResult, ValueTask<bool>>?, TimeSpan?>(
                (_, r, f, _, _) => { resume = r; failure = f; })
            .ReturnsAsync(_waiter.Object);

        await new RecoverableAsyncResponseBuilder(_recoverableSubscriber.Object)
            .For<OperationResult>("corr-1")
            .OnLostSubscriberResume<IRecoverySpy>(spy => spy.OnResume(Placeholder.Payload<OperationResult>()))
            .OnLostSubscriberFailure<IRecoverySpy>(spy => spy.OnFailure(Placeholder.Exception()))
            .WaitAsync();

        Assert.NotNull(resume);
        Assert.Equal(nameof(IRecoverySpy.OnResume), resume!.MethodName);
        Assert.Equal(PlaceholderType.Payload, Assert.Single(resume.Params).Placeholder);
        Assert.NotNull(failure);
        Assert.Equal(nameof(IRecoverySpy.OnFailure), failure!.MethodName);
        Assert.Equal(PlaceholderType.Exception, Assert.Single(failure.Params).Placeholder);
    }

    [Fact]
    public async Task RecoverableBuilder_OrdinaryInterfaceDispatchStillUsesRecoverableWaiter()
    {
        var correlationIds = new List<string>();
        _recoverableSubscriber
            .Setup(s => s.CreateRecoverableResponseWaiter<OperationResult>(
                It.IsAny<string>(),
                null,
                null,
                null,
                null))
            .Callback<string, ReflectionCallDto?, ReflectionCallDto?, Func<OperationResult, ValueTask<bool>>?, TimeSpan?>(
                (correlationId, _, _, _, _) => correlationIds.Add(correlationId))
            .ReturnsAsync(_waiter.Object);

        IAsyncResponseBuilder builder = new RecoverableAsyncResponseBuilder(_recoverableSubscriber.Object);

        await builder.For<OperationResult>("corr-attached").WaitAsync();
        await builder.For<OperationResult>().WaitAsync(_ => Task.CompletedTask);

        Assert.Collection(
            correlationIds,
            correlationId => Assert.Equal("corr-attached", correlationId),
            correlationId => Assert.False(string.IsNullOrWhiteSpace(correlationId)));
    }

    [Fact]
    public async Task RecoverableAttachedBuilder_InterfaceFluentMethodsPassConfiguredOptions()
    {
        ReflectionCallDto? resume = null;
        ReflectionCallDto? failure = null;
        TimeSpan? timeout = null;
        Func<OperationResult, ValueTask<bool>>? predicate = null;
        _recoverableSubscriber
            .Setup(s => s.CreateRecoverableResponseWaiter<OperationResult>(
                "corr-1",
                It.IsAny<ReflectionCallDto?>(),
                It.IsAny<ReflectionCallDto?>(),
                It.IsAny<Func<OperationResult, ValueTask<bool>>?>(),
                It.IsAny<TimeSpan?>()))
            .Callback<string, ReflectionCallDto?, ReflectionCallDto?, Func<OperationResult, ValueTask<bool>>?, TimeSpan?>(
                (_, r, f, p, t) => { resume = r; failure = f; predicate = p; timeout = t; })
            .ReturnsAsync(_waiter.Object);
        var provider = new Mock<IAsyncResponseReplyTargetProvider>();
        var replyTarget = ReplyTarget("default");
        provider.Setup(p => p.GetReplyTarget(null)).Returns(replyTarget);
        var resumeCallback = RecoveryCallback(nameof(IRecoverySpy.OnResume), PlaceholderType.Payload);
        var failureCallback = RecoveryCallback(nameof(IRecoverySpy.OnFailure), PlaceholderType.Exception);

        IRecoverableAsyncResponseAttachedBuilder<OperationResult> builder =
            new RecoverableAsyncResponseBuilder(_recoverableSubscriber.Object, null, provider.Object)
                .For<OperationResult>("corr-1");

        await builder
            .OnLostSubscriberResume(resumeCallback)
            .OnLostSubscriberFailure(failureCallback)
            .WithTimeout(TimeSpan.FromSeconds(3))
            .WithReplyTarget()
            .Until(payload => payload.Status == OperationStatus.Completed)
            .WaitAsync();

        AssertCopyOf(resumeCallback, resume);
        AssertCopyOf(failureCallback, failure);
        Assert.Equal(TimeSpan.FromSeconds(3), timeout);
        Assert.NotNull(predicate);
        Assert.True(await predicate!(new OperationResult { Status = OperationStatus.Completed }));
        Assert.False(await predicate(new OperationResult { Status = OperationStatus.Running }));
        provider.Verify(p => p.GetReplyTarget(null), Times.Once);
    }

    [Fact]
    public async Task RecoverableAttachedBuilder_InterfaceReplyTargetVariantsResolve()
    {
        _recoverableSubscriber
            .Setup(s => s.CreateRecoverableResponseWaiter<OperationResult>(
                It.IsAny<string>(),
                It.IsAny<ReflectionCallDto?>(),
                It.IsAny<ReflectionCallDto?>(),
                It.IsAny<Func<OperationResult, ValueTask<bool>>?>(),
                It.IsAny<TimeSpan?>()))
            .ReturnsAsync(_waiter.Object);
        var provider = new Mock<IAsyncResponseReplyTargetProvider>();
        var namedTarget = ReplyTarget("regional");
        provider.Setup(p => p.GetReplyTarget("regional")).Returns(namedTarget);

        IRecoverableAsyncResponseAttachedBuilder<OperationResult> namedBuilder =
            new RecoverableAsyncResponseBuilder(_recoverableSubscriber.Object, null, provider.Object)
                .For<OperationResult>("corr-named");

        await namedBuilder
            .WithReplyTarget("regional")
            .Until(payload => Task.FromResult(payload.Status == OperationStatus.Completed))
            .WaitAsync();

        IRecoverableAsyncResponseAttachedBuilder<OperationResult> explicitBuilder =
            new RecoverableAsyncResponseBuilder(_recoverableSubscriber.Object)
                .For<OperationResult>("corr-explicit");

        await explicitBuilder
            .WithReplyTarget(ReplyTarget("explicit"))
            .WaitAsync();

        provider.Verify(p => p.GetReplyTarget("regional"), Times.Once);
    }

    [Fact]
    public async Task RecoverableTriggeredBuilder_InterfaceReplyTargetVariantsPassRequestContext()
    {
        _recoverableSubscriber
            .Setup(s => s.CreateRecoverableResponseWaiter<OperationResult>(
                It.IsAny<string>(),
                It.IsAny<ReflectionCallDto?>(),
                It.IsAny<ReflectionCallDto?>(),
                It.IsAny<Func<OperationResult, ValueTask<bool>>?>(),
                It.IsAny<TimeSpan?>()))
            .ReturnsAsync(_waiter.Object);
        var provider = new Mock<IAsyncResponseReplyTargetProvider>();
        var defaultTarget = ReplyTarget("default");
        var namedTarget = ReplyTarget("regional");
        provider.Setup(p => p.GetReplyTarget(null)).Returns(defaultTarget);
        provider.Setup(p => p.GetReplyTarget("regional")).Returns(namedTarget);

        IRecoverableAsyncResponseTriggeredBuilder<OperationResult> defaultBuilder =
            new RecoverableAsyncResponseBuilder(_recoverableSubscriber.Object, null, provider.Object)
                .For<OperationResult>();
        AsyncResponseReplyTarget? observedDefault = null;
        await defaultBuilder.WithReplyTarget().WaitAsync(context =>
        {
            observedDefault = context.ReplyTarget;
            return Task.CompletedTask;
        });

        IRecoverableAsyncResponseTriggeredBuilder<OperationResult> namedBuilder =
            new RecoverableAsyncResponseBuilder(_recoverableSubscriber.Object, null, provider.Object)
                .For<OperationResult>();
        AsyncResponseReplyTarget? observedNamed = null;
        await namedBuilder.WithReplyTarget("regional").WaitAsync(context =>
        {
            observedNamed = context.ReplyTarget;
            return Task.CompletedTask;
        });

        IRecoverableAsyncResponseTriggeredBuilder<OperationResult> explicitBuilder =
            new RecoverableAsyncResponseBuilder(_recoverableSubscriber.Object)
                .For<OperationResult>();
        var explicitTarget = ReplyTarget("explicit");
        AsyncResponseReplyTarget? observedExplicit = null;
        await explicitBuilder.WithReplyTarget(explicitTarget).WaitAsync(context =>
        {
            observedExplicit = context.ReplyTarget;
            return Task.CompletedTask;
        });

        Assert.Same(defaultTarget, observedDefault);
        Assert.Same(namedTarget, observedNamed);
        Assert.Same(explicitTarget, observedExplicit);
        provider.Verify(p => p.GetReplyTarget(null), Times.Once);
        provider.Verify(p => p.GetReplyTarget("regional"), Times.Once);
    }

    [Fact]
    public void OrdinaryBuilderInterfaces_DoNotExposeLostSubscriberCallbacks()
    {
        Assert.DoesNotContain(
            typeof(IAsyncResponseAttachedBuilder<OperationResult>).GetMethods(),
            method => method.Name.StartsWith("OnLostSubscriber", StringComparison.Ordinal));
        Assert.DoesNotContain(
            typeof(IAsyncResponseTriggeredBuilder<OperationResult>).GetMethods(),
            method => method.Name.StartsWith("OnLostSubscriber", StringComparison.Ordinal));
        Assert.Contains(
            typeof(IRecoverableAsyncResponseAttachedBuilder<OperationResult>).GetMethods(),
            method => method.Name == nameof(IRecoverableAsyncResponseAttachedBuilder<OperationResult>.OnLostSubscriberResume));
        Assert.Contains(
            typeof(IRecoverableAsyncResponseTriggeredBuilder<OperationResult>).GetMethods(),
            method => method.Name == nameof(IRecoverableAsyncResponseTriggeredBuilder<OperationResult>.OnLostSubscriberFailure));
    }

    [Fact]
    public async Task EnqueueWorker_WithoutTransport_ThrowsWithGuidance()
    {
        var builder = new AsyncResponseBuilder(_subscriber.Object, null);

        var ex = await Assert.ThrowsAsync<InvalidOperationException>(() =>
            builder.EnqueueWorkerAsync<IRecoverySpy>(spy => spy.OnWorkerJob(42)));

        Assert.Contains("IWorkerTransport", ex.Message);
    }

    [Fact]
    public async Task EnqueueWorker_CapturesAmbientContext()
    {
        var transport = new Mock<IWorkerTransport>();
        WorkerJobEnvelope? published = null;
        transport
            .Setup(t => t.PublishAsync(It.IsAny<WorkerJobEnvelope>(), It.IsAny<CancellationToken>()))
            .Callback<WorkerJobEnvelope, CancellationToken>((job, _) => published = job)
            .Returns(Task.CompletedTask);

        var replyTarget = new AsyncResponseReplyTarget
        {
            Name = "default",
            Transport = "test",
            Address = "test://reply"
        };

        AsyncResponseContext.SetCorrelationId("corr-worker");
        AsyncResponseContext.SetReplyTarget(replyTarget);
        try
        {
            await new AsyncResponseBuilder(_subscriber.Object, transport.Object)
                .EnqueueWorkerAsync<IRecoverySpy>(spy => spy.OnWorkerJob(7));
        }
        finally
        {
            AsyncResponseContext.ClearCorrelationId();
            AsyncResponseContext.ClearReplyTarget();
        }

        Assert.NotNull(published);
        Assert.Equal("corr-worker", published!.CorrelationId);
        Assert.Same(replyTarget, published.ReplyTarget);
        Assert.Equal(nameof(IRecoverySpy.OnWorkerJob), published.Call.MethodName);
        Assert.Equal(7, Assert.Single(published.Call.Params).Value);
    }

    [Theory]
    [InlineData("order-42 ")]
    [InlineData(" order-42")]
    public async Task EnqueueWorker_RejectsANonPortableAmbientCorrelationId(string ambient)
    {
        // Regression (round 29): the worker publish path was the only public entry point that did
        // not apply the portable-id contract. A non-blank ambient id published cleanly and the
        // consumer then drop-ACKed it (WorkerJobExecutor rejects an unusable id and returns, by
        // design), so the job silently never ran while the producer saw success.
        var transport = new Mock<IWorkerTransport>();
        transport
            .Setup(t => t.PublishAsync(It.IsAny<WorkerJobEnvelope>(), It.IsAny<CancellationToken>()))
            .Returns(Task.CompletedTask);

        AsyncResponseContext.SetCorrelationId(ambient);
        try
        {
            await Assert.ThrowsAsync<ArgumentException>(
                () => new AsyncResponseBuilder(_subscriber.Object, transport.Object)
                    .EnqueueWorkerAsync<IRecoverySpy>(spy => spy.OnWorkerJob(7)));
        }
        finally
        {
            AsyncResponseContext.ClearCorrelationId();
        }

        transport.Verify(
            t => t.PublishAsync(It.IsAny<WorkerJobEnvelope>(), It.IsAny<CancellationToken>()),
            Times.Never);
    }

    [Fact]
    public async Task EnqueueWorker_StillAcceptsNoAmbientCorrelationId()
    {
        // The counterpart: fire-and-forget work has no response to publish, so a blank ambient id
        // stays legal and must not be dragged into the guard.
        var transport = new Mock<IWorkerTransport>();
        transport
            .Setup(t => t.PublishAsync(It.IsAny<WorkerJobEnvelope>(), It.IsAny<CancellationToken>()))
            .Returns(Task.CompletedTask);

        AsyncResponseContext.ClearCorrelationId();

        await new AsyncResponseBuilder(_subscriber.Object, transport.Object)
            .EnqueueWorkerAsync<IRecoverySpy>(spy => spy.OnWorkerJob(7));

        transport.Verify(
            t => t.PublishAsync(It.IsAny<WorkerJobEnvelope>(), It.IsAny<CancellationToken>()),
            Times.Once);
    }

    [Fact]
    public async Task EnqueueWorker_PassesCancellationToTransport()
    {
        var transport = new Mock<IWorkerTransport>();
        CancellationToken observed = default;
        transport
            .Setup(t => t.PublishAsync(It.IsAny<WorkerJobEnvelope>(), It.IsAny<CancellationToken>()))
            .Callback<WorkerJobEnvelope, CancellationToken>((_, token) => observed = token)
            .Returns(Task.CompletedTask);
        using var source = new CancellationTokenSource();
        var builder = new AsyncResponseBuilder(_subscriber.Object, transport.Object);

        await builder.EnqueueWorkerAsync<IRecoverySpy>(spy => spy.OnWorkerJob(7), source.Token);

        Assert.Equal(source.Token, observed);
    }

    [Fact]
    public void WithTimeout_RejectsNonPositiveTimeout()
    {
        var builder = new AsyncResponseBuilder(_subscriber.Object).For<OperationResult>("corr-1");

        Assert.Throws<ArgumentOutOfRangeException>(() => builder.WithTimeout(TimeSpan.Zero));
        Assert.Throws<ArgumentOutOfRangeException>(() => builder.WithTimeout(TimeSpan.FromTicks(-1)));
    }

    [Theory]
    [InlineData(null)]
    [InlineData("")]
    [InlineData("   ")]
    public void For_WithBlankCorrelationId_Throws(string? correlationId)
    {
        var builder = new AsyncResponseBuilder(_subscriber.Object);

        Assert.Throws<ArgumentNullException>(() => builder.For<OperationResult>(correlationId!));
    }

    [Fact]
    public async Task WithReplyTarget_WithoutProvider_ThrowsWithGuidance()
    {
        var builder = new AsyncResponseBuilder(_subscriber.Object)
            .For<OperationResult>()
            .WithReplyTarget();

        var ex = await Assert.ThrowsAsync<InvalidOperationException>(() =>
            builder.WaitAsync(_ => Task.CompletedTask));

        Assert.Contains("reply target provider", ex.Message, StringComparison.OrdinalIgnoreCase);
    }

    [Fact]
    public void WithReplyTarget_RejectsBlankName()
    {
        var builder = new AsyncResponseBuilder(_subscriber.Object).For<OperationResult>("corr-1");

        Assert.Throws<ArgumentException>(() => builder.WithReplyTarget(" "));
    }

    [Theory]
    [InlineData(null, "transport", "test://reply")]
    [InlineData("default", null, "test://reply")]
    [InlineData("default", "transport", null)]
    public void WithReplyTarget_ValidatesExplicitTarget(string? name, string? transport, string? address)
    {
        var builder = new AsyncResponseBuilder(_subscriber.Object).For<OperationResult>("corr-1");

        Assert.ThrowsAny<ArgumentException>(() => builder.WithReplyTarget(new AsyncResponseReplyTarget
        {
            Name = name!,
            Transport = transport!,
            Address = address!
        }));
    }

    [Fact]
    public void Until_RejectsNullPredicates()
    {
        var builder = new AsyncResponseBuilder(_subscriber.Object).For<OperationResult>("corr-1");

        Assert.Throws<ArgumentNullException>(() => builder.Until((Func<OperationResult, bool>)null!));
        Assert.Throws<ArgumentNullException>(() => builder.Until((Func<OperationResult, Task<bool>>)null!));
    }

    [Fact]
    public async Task TriggeredBuilder_InterfaceFluentMethodsPassConfiguredOptions()
    {
        ReflectionCallDto? resume = null;
        ReflectionCallDto? failure = null;
        TimeSpan? timeout = null;
        Func<OperationResult, ValueTask<bool>>? predicate = null;
        _recoverableSubscriber
            .Setup(s => s.CreateRecoverableResponseWaiter<OperationResult>(
                It.IsAny<string>(), It.IsAny<ReflectionCallDto?>(), It.IsAny<ReflectionCallDto?>(),
                It.IsAny<Func<OperationResult, ValueTask<bool>>?>(), It.IsAny<TimeSpan?>()))
            .Callback<string, ReflectionCallDto?, ReflectionCallDto?, Func<OperationResult, ValueTask<bool>>?, TimeSpan?>(
                (_, r, f, p, t) => { resume = r; failure = f; predicate = p; timeout = t; })
            .ReturnsAsync(_waiter.Object);
        var resumeCallback = new ReflectionCallDto
        {
            ServiceInterfaceFullName = typeof(IRecoverySpy).FullName!,
            MethodName = nameof(IRecoverySpy.OnResume),
            Params = [CallbackParam.ForPlaceholder(PlaceholderType.Payload)]
        };
        var failureCallback = new ReflectionCallDto
        {
            ServiceInterfaceFullName = typeof(IRecoverySpy).FullName!,
            MethodName = nameof(IRecoverySpy.OnFailure),
            Params = [CallbackParam.ForPlaceholder(PlaceholderType.Exception)]
        };

        IRecoverableAsyncResponseTriggeredBuilder<OperationResult> builder = new RecoverableAsyncResponseBuilder(_recoverableSubscriber.Object)
            .For<OperationResult>();

        await builder
            .OnLostSubscriberResume(resumeCallback)
            .OnLostSubscriberFailure(failureCallback)
            .WithTimeout(TimeSpan.FromSeconds(3))
            .Until(payload => payload.Status == OperationStatus.Completed)
            .WaitAsync(_ => Task.CompletedTask);

        AssertCopyOf(resumeCallback, resume);
        AssertCopyOf(failureCallback, failure);
        Assert.Equal(TimeSpan.FromSeconds(3), timeout);
        Assert.NotNull(predicate);
        Assert.True(await predicate!(new OperationResult { Status = OperationStatus.Completed }));
        Assert.False(await predicate(new OperationResult { Status = OperationStatus.Running }));
    }

    [Fact]
    public async Task TriggeredBuilder_TaskPredicateViaOrdinaryInterface_PassesConfiguredOptions()
    {
        Func<OperationResult, ValueTask<bool>>? predicate = null;
        _subscriber
            .Setup(s => s.CreateResponseWaiter<OperationResult>(
                It.IsAny<string>(),
                It.IsAny<Func<OperationResult, ValueTask<bool>>?>(),
                It.IsAny<TimeSpan?>()))
            .Callback<string, Func<OperationResult, ValueTask<bool>>?, TimeSpan?>(
                (_, p, _) => predicate = p)
            .ReturnsAsync(_waiter.Object);

        IAsyncResponseTriggeredBuilder<OperationResult> builder =
            new AsyncResponseBuilder(_subscriber.Object).For<OperationResult>();

        await builder
            .Until(payload => Task.FromResult(payload.Status == OperationStatus.Completed))
            .WaitAsync(_ => Task.CompletedTask);

        Assert.NotNull(predicate);
        Assert.True(await predicate!(new OperationResult { Status = OperationStatus.Completed }));
        Assert.False(await predicate(new OperationResult { Status = OperationStatus.Running }));
    }

    [Fact]
    public void RecoverableBuilder_RejectsNullReflectionCallbacks()
    {
        IRecoverableAsyncResponseAttachedBuilder<OperationResult> attached =
            new RecoverableAsyncResponseBuilder(_recoverableSubscriber.Object).For<OperationResult>("corr-1");
        IRecoverableAsyncResponseTriggeredBuilder<OperationResult> triggered =
            new RecoverableAsyncResponseBuilder(_recoverableSubscriber.Object).For<OperationResult>();

        Assert.Throws<ArgumentNullException>(() => attached.OnLostSubscriberResume((ReflectionCallDto)null!));
        Assert.Throws<ArgumentNullException>(() => attached.OnLostSubscriberFailure((ReflectionCallDto)null!));
        Assert.Throws<ArgumentNullException>(() => triggered.OnLostSubscriberResume((ReflectionCallDto)null!));
        Assert.Throws<ArgumentNullException>(() => triggered.OnLostSubscriberFailure((ReflectionCallDto)null!));
    }

    [Fact]
    public async Task TriggeredBuilder_ExpressionCallbacksAndTaskPredicate_PassConfiguredOptions()
    {
        ReflectionCallDto? resume = null;
        ReflectionCallDto? failure = null;
        Func<OperationResult, ValueTask<bool>>? predicate = null;
        _recoverableSubscriber
            .Setup(s => s.CreateRecoverableResponseWaiter<OperationResult>(
                It.IsAny<string>(), It.IsAny<ReflectionCallDto?>(), It.IsAny<ReflectionCallDto?>(),
                It.IsAny<Func<OperationResult, ValueTask<bool>>?>(), It.IsAny<TimeSpan?>()))
            .Callback<string, ReflectionCallDto?, ReflectionCallDto?, Func<OperationResult, ValueTask<bool>>?, TimeSpan?>(
                (_, r, f, p, _) => { resume = r; failure = f; predicate = p; })
            .ReturnsAsync(_waiter.Object);

        IRecoverableAsyncResponseTriggeredBuilder<OperationResult> builder = new RecoverableAsyncResponseBuilder(_recoverableSubscriber.Object)
            .For<OperationResult>();

        await builder
            .OnLostSubscriberResume<IRecoverySpy>(spy => spy.OnResume(Placeholder.Payload<OperationResult>()))
            .OnLostSubscriberFailure<IRecoverySpy>(spy => spy.OnFailure(Placeholder.Exception()))
            .Until(payload => Task.FromResult(payload.Status == OperationStatus.Completed))
            .WaitAsync(_ => Task.CompletedTask);

        Assert.Equal(nameof(IRecoverySpy.OnResume), resume!.MethodName);
        Assert.Equal(nameof(IRecoverySpy.OnFailure), failure!.MethodName);
        Assert.NotNull(predicate);
        Assert.True(await predicate!(new OperationResult { Status = OperationStatus.Completed }));
    }

    [Fact]
    public async Task AttachedBuilder_ExplicitReplyTargetAndTaskPredicate_ArePassedToSubscriber()
    {
        AsyncResponseReplyTarget? observedReplyTarget = null;
        Func<OperationResult, ValueTask<bool>>? predicate = null;
        _subscriber
            .Setup(s => s.CreateResponseWaiter<OperationResult>(
                "corr-1", It.IsAny<Func<OperationResult, ValueTask<bool>>?>(), It.IsAny<TimeSpan?>()))
            .Callback<string, Func<OperationResult, ValueTask<bool>>?, TimeSpan?>(
                (_, p, _) => predicate = p)
            .ReturnsAsync(_waiter.Object);
        var replyTarget = new AsyncResponseReplyTarget
        {
            Name = "explicit",
            Transport = "test",
            Address = "test://explicit"
        };

        await new AsyncResponseBuilder(_subscriber.Object)
            .For<OperationResult>("corr-1")
            .WithReplyTarget(replyTarget)
            .Until(payload => Task.FromResult(payload.Status == OperationStatus.Completed))
            .WaitAsync();

        Assert.NotNull(predicate);
        Assert.True(await predicate!(new OperationResult { Status = OperationStatus.Completed }));
        Assert.False(await predicate(new OperationResult { Status = OperationStatus.Running }));
        _waiter.Verify(w => w.DisposeAsync(), Times.Once);

        await new AsyncResponseBuilder(_subscriber.Object)
            .For<OperationResult>()
            .WithReplyTarget(replyTarget)
            .WaitAsync(context =>
            {
                observedReplyTarget = context.ReplyTarget;
                return Task.CompletedTask;
            });

        Assert.Same(replyTarget, observedReplyTarget);
    }

    [Fact]
    public async Task EnqueueWorker_ExpressionOverloadsSupportActionAndValueTask()
    {
        var transport = new Mock<IWorkerTransport>();
        var calls = new List<ReflectionCallDto>();
        transport
            .Setup(t => t.PublishAsync(It.IsAny<WorkerJobEnvelope>(), It.IsAny<CancellationToken>()))
            .Callback<WorkerJobEnvelope, CancellationToken>((job, _) => calls.Add(job.Call))
            .Returns(Task.CompletedTask);
        var builder = new AsyncResponseBuilder(_subscriber.Object, transport.Object);

        await builder.EnqueueWorkerAsync<IExpressionWorker>(worker => worker.Run(42));
        await builder.EnqueueWorkerAsync<IExpressionWorker>(worker => worker.RunAsync());

        Assert.Collection(
            calls,
            call =>
            {
                Assert.Equal(nameof(IExpressionWorker.Run), call.MethodName);
                Assert.Equal(42, Assert.Single(call.Params).Value);
            },
            call => Assert.Equal(nameof(IExpressionWorker.RunAsync), call.MethodName));
    }

    [Fact]
    public void UpperBoundEstimate_ToleratesAReplyTargetWithNullProperties()
    {
        // Regression: an inbound job's "Properties":null overwrites the initializer, and the
        // estimator's foreach over it threw NullReferenceException.
        var envelope = new WorkerJobEnvelope
        {
            Call = new ReflectionCallDto { ServiceInterfaceFullName = "S", MethodName = "M", Params = [] },
            ReplyTarget = new AsyncResponseReplyTarget { Name = "default", Transport = "test", Address = "test://default", Properties = null! }
        };

        Assert.True(AsyncResponseBuilderBase.TryEstimateUpperBound(envelope, out var upperBound));
        Assert.True(upperBound >= AsyncResponseJson.Serialize(envelope).Length);
    }

    [Fact]
    public async Task WorkerJobWithANullReplyTargetPropertiesMap_CanStillEnqueueFromItsHandler()
    {
        // Regression: the worker executor pushes the job's reply target ambiently, every enqueue
        // the handler makes copies it, and the producer-side size estimate dereferenced its
        // Properties — so a job carrying "Properties":null failed on EVERY delivery for any
        // handler that enqueues (a durable flow's own wake-ups included).
        var transport = new Mock<IWorkerTransport>();
        var published = new List<WorkerJobEnvelope>();
        transport
            .Setup(t => t.PublishAsync(It.IsAny<WorkerJobEnvelope>(), It.IsAny<CancellationToken>()))
            .Callback<WorkerJobEnvelope, CancellationToken>((job, _) => published.Add(job))
            .Returns(Task.CompletedTask);
        var services = new ServiceCollection();
        services.AddSingleton(typeof(ILogger<>), typeof(NullLogger<>));
        services.AddSingleton(transport.Object);
        services.AddSingleton<IChainingWorker, ChainingWorker>();
        services.AddAsyncResponse().WithInMemoryChannel();
        await using var provider = services.BuildServiceProvider();

        var json = AsyncResponseJson.Serialize(new WorkerJobEnvelope
        {
            Call = new ReflectionCallDto
            {
                ServiceInterfaceFullName = typeof(IChainingWorker).FullName!,
                MethodName = nameof(IChainingWorker.ChainAsync),
                Params = []
            },
            ReplyTarget = ReplyTarget("default")
        }).Replace("\"Properties\":{}", "\"Properties\":null", StringComparison.Ordinal);
        Assert.Contains("\"Properties\":null", json, StringComparison.Ordinal);

        await provider.GetRequiredService<IAsyncResponseIngress>().HandleWorkerMessageAsync(json);

        var chained = Assert.Single(published);
        Assert.Equal(nameof(IExpressionWorker.Run), chained.Call.MethodName);
        Assert.Equal("default", chained.ReplyTarget?.Name);

        // The target the handler saw ambiently (and every enqueue copied) reads as an empty map,
        // not null: pre-fix a handler reading AsyncResponseContext.ReplyTarget!.Properties threw
        // NullReferenceException on every delivery of such a job.
        Assert.NotNull(chained.ReplyTarget!.Properties);
        Assert.Empty(chained.ReplyTarget.Properties);
    }

    [Fact]
    public void ReplyTargetProperties_AssignedNull_ReadsAsAnEmptyMap()
    {
        // The contract is non-nullable, so the accessor holds it: a foreign producer's wire null
        // and a hand-built null both read back empty, and a real map is kept as given.
        var parsed = System.Text.Json.JsonSerializer.Deserialize<AsyncResponseReplyTarget>(
            """{"Name":"default","Transport":"test","Address":"test://default","Properties":null}""",
            AsyncResponseJson.Default)!;
        Assert.NotNull(parsed.Properties);
        Assert.Empty(parsed.Properties);

        var built = new AsyncResponseReplyTarget { Name = "n", Transport = "t", Address = "a", Properties = null! };
        Assert.NotNull(built.Properties);
        Assert.Empty(built.Properties);

        var map = new Dictionary<string, string>(StringComparer.Ordinal) { ["topicId"] = "replies" };
        Assert.Same(map, new AsyncResponseReplyTarget { Name = "n", Transport = "t", Address = "a", Properties = map }.Properties);
    }

    public interface IChainingWorker
    {
        Task ChainAsync();
    }

    public sealed class ChainingWorker(IAsyncResponseBuilder builder) : IChainingWorker
    {
        public Task ChainAsync() => builder.EnqueueWorkerAsync<IExpressionWorker>(worker => worker.Run(1));
    }

    [Fact]
    public async Task DelayedEnqueue_ThatOnlyFitsTheBudgetBeforeItsRedelayHop_ThrowsAtTheProducer()
    {
        // Regression: the producer measured a delayed envelope as published, with
        // "LastRedelayRemaining":null. The worker executor re-publishes an early delivery (a hop
        // capped by MaxPublishDelay) after stamping the remaining delay there, so an envelope
        // within a few characters of the limit passed the producer check and its hop was then
        // acknowledged WITHOUT executing by the consuming ingress: the job silently never ran.
        var clock = new FixedClock(new DateTimeOffset(2026, 1, 1, 0, 0, 0, TimeSpan.Zero));
        var delay = TimeSpan.FromHours(1);
        var padding = new string('x', 2000);

        var measuring = new CapturingDelayedTransport();
        await Producer(measuring, clock, limit: null).EnqueueWorkerAsync<IPaddedWorker>(worker => worker.RunAsync(padding), delay);
        var envelope = Assert.Single(measuring.Published);
        var published = AsyncResponseJson.Serialize(envelope).Length;

        // What the ingress measures on the re-published hop: longer than the budget used below.
        envelope.LastRedelayRemaining = new TimeSpan(0, 44, 59) + TimeSpan.FromTicks(9_876_543);
        Assert.True(AsyncResponseJson.Serialize(envelope).Length > published + 5);

        var budgeted = new CapturingDelayedTransport();
        var ex = await Assert.ThrowsAsync<WorkerJobTooLargeException>(() =>
            Producer(budgeted, clock, limit: published + 5).EnqueueWorkerAsync<IPaddedWorker>(worker => worker.RunAsync(padding), delay));
        Assert.Equal(published + 5, ex.Limit);
        Assert.Empty(budgeted.Published);

        // The worst-case hop is accounted for exactly, not with extra slack: the stamped remainder,
        // after the flow engine's own-job re-publish has widened the due time.
        var exact = new CapturingDelayedTransport();
        await Producer(exact, clock, limit: published + AsyncResponseBuilderBase.MaxDueTimeWideningGrowth + AsyncResponseBuilderBase.MaxRedelayHopGrowth)
            .EnqueueWorkerAsync<IPaddedWorker>(worker => worker.RunAsync(padding), delay);
        Assert.Single(exact.Published);
    }

    [Fact]
    public async Task ImmediateEnqueue_ThatOnlyFitsTheBudgetBeforeAnOwnJobRepublish_ThrowsAtTheProducer()
    {
        // Regression: an immediate job was measured with no hop growth at all, as "never
        // re-published". The durable-flow engine does re-publish one — its own job, as the same
        // job past a live holder's lease — and that copy gains a due time ("NotBeforeUtc":null
        // becomes a 30-character instant), then a remaining-delay stamp if delivered early. A
        // flow start or wake-up job within that margin of the limit passed here and its hop was
        // acknowledged WITHOUT executing by the consuming ingress: the only copy, gone.
        var clock = new FixedClock(new DateTimeOffset(2026, 1, 1, 0, 0, 0, TimeSpan.Zero));
        var padding = new string('x', 2000);

        var measuring = new CapturingDelayedTransport();
        await Producer(measuring, clock, limit: null).EnqueueWorkerAsync<IPaddedWorker>(worker => worker.RunAsync(padding));
        var envelope = Assert.Single(measuring.Published);
        var published = AsyncResponseJson.Serialize(envelope).Length;

        // What the ingress measures on the re-published, then early-delivered, hop.
        var hop = DurableFlowExecutor.CopyForRedelay(envelope, new DateTime(2026, 1, 1, 0, 59, 59, DateTimeKind.Utc).AddTicks(1_234_567));
        hop.LastRedelayRemaining = new TimeSpan(0, 44, 59) + TimeSpan.FromTicks(9_876_543);
        Assert.True(AsyncResponseJson.Serialize(hop).Length > published + 26);

        var budgeted = new CapturingDelayedTransport();
        var ex = await Assert.ThrowsAsync<WorkerJobTooLargeException>(() =>
            Producer(budgeted, clock, limit: published + 26).EnqueueWorkerAsync<IPaddedWorker>(worker => worker.RunAsync(padding)));
        Assert.Equal(published + 26, ex.Limit);
        Assert.Empty(budgeted.Published);

        var exact = new CapturingDelayedTransport();
        await Producer(exact, clock, limit: published + AsyncResponseBuilderBase.MaxDueTimeStampGrowth + AsyncResponseBuilderBase.MaxRedelayHopGrowth)
            .EnqueueWorkerAsync<IPaddedWorker>(worker => worker.RunAsync(padding));
        Assert.Single(exact.Published);
    }

    [Fact]
    public void DueTimeGrowthConstants_CoverTheWidestOwnJobRepublish()
    {
        // The flow engine's own-job hop (CopyForRedelay) stamps "now + delay" as the due time:
        // a round-trip UTC instant with up to seven fraction digits. From null it grows by at
        // most MaxDueTimeStampGrowth; replacing a whole-second due time, by at most
        // MaxDueTimeWideningGrowth. The early-delivery stamp on that hop is pinned below.
        var widest = new DateTime(2026, 9, 26, 12, 34, 56, DateTimeKind.Utc).AddTicks(1_234_567);
        var immediate = new WorkerJobEnvelope
        {
            Call = new ReflectionCallDto { ServiceInterfaceFullName = "S", MethodName = "M", Params = [] },
            JobId = Guid.NewGuid().ToString("N")
        };
        var delayed = DurableFlowExecutor.CopyForRedelay(immediate, new DateTime(2026, 9, 26, 12, 0, 0, DateTimeKind.Utc));

        foreach (var due in new[] { widest, DateTime.MaxValue, new DateTime(9999, 12, 31, 23, 59, 59, DateTimeKind.Utc).AddTicks(9_999_999) })
        {
            var fromImmediate = AsyncResponseJson.Serialize(DurableFlowExecutor.CopyForRedelay(immediate, due)).Length - AsyncResponseJson.Serialize(immediate).Length;
            Assert.True(fromImmediate <= AsyncResponseBuilderBase.MaxDueTimeStampGrowth, $"{due:O}: the immediate job grows by {fromImmediate}");

            var fromDelayed = AsyncResponseJson.Serialize(DurableFlowExecutor.CopyForRedelay(delayed, due)).Length - AsyncResponseJson.Serialize(delayed).Length;
            Assert.True(fromDelayed <= AsyncResponseBuilderBase.MaxDueTimeWideningGrowth, $"{due:O}: the delayed job grows by {fromDelayed}");
        }

        Assert.Equal(
            AsyncResponseBuilderBase.MaxDueTimeStampGrowth,
            AsyncResponseJson.Serialize(DurableFlowExecutor.CopyForRedelay(immediate, widest)).Length - AsyncResponseJson.Serialize(immediate).Length);
    }

    [Fact]
    public void MaxRedelayHopGrowth_CoversTheWidestStampedRemainder()
    {
        var envelope = new WorkerJobEnvelope
        {
            Call = new ReflectionCallDto { ServiceInterfaceFullName = "S", MethodName = "M", Params = [] },
            NotBeforeUtc = DateTime.UnixEpoch
        };
        var published = AsyncResponseJson.Serialize(envelope).Length;

        foreach (var remaining in new[] { TimeSpan.MinValue, TimeSpan.MaxValue, AsyncResponseChannelOptions.MaxPersistenceTtl })
        {
            envelope.LastRedelayRemaining = remaining;
            envelope.RedelayStallCount = 3;
            var growth = AsyncResponseJson.Serialize(envelope).Length - published;
            Assert.True(growth <= AsyncResponseBuilderBase.MaxRedelayHopGrowth, $"{remaining}: the hop grows by {growth}");
        }
    }

    private AsyncResponseBuilder Producer(IWorkerTransport transport, TimeProvider clock, int? limit)
        => new(
            _subscriber.Object,
            transport,
            timeProvider: clock,
            options: Microsoft.Extensions.Options.Options.Create(new AsyncResponseOptions { MaxInboundMessageChars = limit }));

    public interface IPaddedWorker
    {
        Task RunAsync(string payload);
    }

    private sealed class FixedClock(DateTimeOffset now) : TimeProvider
    {
        public override DateTimeOffset GetUtcNow() => now;
    }

    /// <summary>A delayed-capable transport whose per-hop cap is shorter than the delays above, so jobs travel in hops.</summary>
    private sealed class CapturingDelayedTransport : IDelayedWorkerTransport
    {
        public List<WorkerJobEnvelope> Published { get; } = [];

        public TimeSpan MaxPublishDelay => TimeSpan.FromMinutes(15);

        public Task PublishAsync(WorkerJobEnvelope job, CancellationToken cancellationToken = default)
        {
            Published.Add(job);
            return Task.CompletedTask;
        }

        public Task PublishAsync(WorkerJobEnvelope job, TimeSpan delay, CancellationToken cancellationToken = default)
            => PublishAsync(job, cancellationToken);
    }

    private static AsyncResponseReplyTarget ReplyTarget(string name) => new()
    {
        Name = name,
        Transport = "test",
        Address = $"test://{name}"
    };

    private static ReflectionCallDto RecoveryCallback(string methodName, PlaceholderType placeholder) => new()
    {
        ServiceInterfaceFullName = typeof(IRecoverySpy).FullName!,
        MethodName = methodName,
        Params = [CallbackParam.ForPlaceholder(placeholder)]
    };

    /// <summary>
    /// A descriptor the caller handed a builder overload reaches the subscriber as an equal COPY
    /// (descriptor, Params array and every CallbackParam), never the caller's own instances.
    /// </summary>
    private static void AssertCopyOf(ReflectionCallDto expected, ReflectionCallDto? actual)
    {
        Assert.NotNull(actual);
        Assert.NotSame(expected, actual);
        Assert.NotSame(expected.Params, actual!.Params);
        Assert.Equal(expected.ServiceInterfaceFullName, actual.ServiceInterfaceFullName);
        Assert.Equal(expected.MethodName, actual.MethodName);
        Assert.Equal(expected.Params.Length, actual.Params.Length);
        for (var i = 0; i < expected.Params.Length; i++)
        {
            Assert.NotSame(expected.Params[i], actual.Params[i]);
            Assert.Equal(expected.Params[i].Placeholder, actual.Params[i].Placeholder);
            Assert.Equal(expected.Params[i].Value, actual.Params[i].Value);
        }
    }

    [Fact]
    public async Task RecoverableBuilder_DescriptorOverloads_RegisterACopy_SoAReusedTemplateCannotAliasRegistrations()
    {
        // Regression: the builder handed the caller's descriptor straight through, and the
        // in-memory recovery store keeps what it is given by reference (a durable store
        // serializes it at save). A caller reusing one template — Params[0].Value = order id
        // before each registration — left every in-memory registration aliasing that one object:
        // after a (harness) restart each late response resumed with the LAST order id.
        var registered = new List<ReflectionCallDto?>();
        _recoverableSubscriber
            .Setup(s => s.CreateRecoverableResponseWaiter<OperationResult>(
                It.IsAny<string>(),
                It.IsAny<ReflectionCallDto?>(),
                It.IsAny<ReflectionCallDto?>(),
                It.IsAny<Func<OperationResult, ValueTask<bool>>?>(),
                It.IsAny<TimeSpan?>()))
            .Callback<string, ReflectionCallDto?, ReflectionCallDto?, Func<OperationResult, ValueTask<bool>>?, TimeSpan?>(
                (_, resume, failure, _, _) => { registered.Add(resume); registered.Add(failure); })
            .ReturnsAsync(_waiter.Object);
        var template = new ReflectionCallDto
        {
            ServiceInterfaceFullName = typeof(IRecoverySpy).FullName!,
            MethodName = nameof(IRecoverySpy.OnWorkerJob),
            Params = [CallbackParam.ForValue(0)]
        };

        foreach (var orderId in new[] { 1, 2 })
        {
            template.Params[0].Value = orderId;
            IRecoverableAsyncResponseAttachedBuilder<OperationResult> builder =
                new RecoverableAsyncResponseBuilder(_recoverableSubscriber.Object).For<OperationResult>($"corr-order-{orderId}");
            await builder.OnLostSubscriberResume(template).OnLostSubscriberFailure(template).WaitAsync();
        }

        template.Params[0].Value = 99;

        Assert.Equal(4, registered.Count);
        Assert.Equal(new[] { 1, 1, 2, 2 }, registered.Select(descriptor => (int)descriptor!.Params[0].Value!).ToArray());
        Assert.All(registered, descriptor => Assert.NotSame(template, descriptor));
    }
}

public interface IExpressionWorker
{
    void Run(int value);
    ValueTask RunAsync();
}
