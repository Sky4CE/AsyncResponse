using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using System.Diagnostics;
using System.Diagnostics.CodeAnalysis;
using System.Linq.Expressions;
using System.Runtime.ExceptionServices;

namespace AsyncResponse;

internal abstract class AsyncResponseBuilderBase(
    IWorkerTransport? _workerTransport = null,
    IAsyncResponseReplyTargetProvider? _replyTargetProvider = null,
    AsyncResponseContextPropagation? _propagation = null,
    TimeProvider? _timeProvider = null,
    IOptions<AsyncResponseOptions>? _options = null)
{
    protected IAsyncResponseReplyTargetProvider? ReplyTargetProvider => _replyTargetProvider;

    protected ILogger? Logger => _propagation?.BuilderLogger;

    // ---------------------------------------------------------------------------------------
    // Producer-side size budget — the ingress's MaxInboundMessageChars, enforced before publish.

    /// <summary>
    /// Worst-case UTF-16 growth of a string under System.Text.Json's default encoder: any code
    /// unit can become a six-character <c>\uXXXX</c> escape (non-ASCII, HTML-sensitive and
    /// control characters all do), and no character ever shrinks.
    /// </summary>
    private const int MaxJsonEscapeFactor = 6;

    /// <summary>Property names, punctuation and the fixed-width members of one envelope, generously.</summary>
    private const int EnvelopeFixedOverhead = 1024;
    private const int PerParamOverhead = 64;
    private const int PerEntryOverhead = 16;
    private const int ScalarOverhead = 64;

    /// <summary>
    /// How much longer a delayed envelope can get on its way to the handler. The worker-job
    /// executor re-publishes an early delivery (a hop capped by the transport's
    /// <see cref="IDelayedWorkerTransport.MaxPublishDelay"/>, or broker imprecision) after
    /// stamping the remaining delay into <see cref="WorkerJobEnvelope.LastRedelayRemaining"/>:
    /// the <c>null</c> measured here becomes a quoted TimeSpan, at widest
    /// <c>"-10675199.02:48:05.4775808"</c> — 28 characters for 4. The stall counter beside it
    /// stays one digit (clamped by the executor).
    /// </summary>
    internal const int MaxRedelayHopGrowth = 24;

    /// <summary>
    /// How much longer an IMMEDIATE envelope can get when the durable-flow engine re-publishes it
    /// as the same job past a live holder's lease: the <c>"NotBeforeUtc":null</c> measured here
    /// becomes a round-trip UTC instant, at widest <c>"2026-09-26T12:34:56.1234567Z"</c> — 30
    /// characters for 4. That hop can then be delivered early and stamped as well
    /// (<see cref="MaxRedelayHopGrowth"/>).
    /// </summary>
    internal const int MaxDueTimeStampGrowth = 26;

    /// <summary>
    /// The same re-publish for a DELAYED envelope replaces its due time: a whole-second instant
    /// (<c>"2026-09-26T12:34:56Z"</c>, 22 characters) widens to the full 30. The copy drops any
    /// stamped remainder, so the early-delivery stamp on the new hop adds at most
    /// <see cref="MaxRedelayHopGrowth"/> on top.
    /// </summary>
    internal const int MaxDueTimeWideningGrowth = 8;

    /// <summary>
    /// Refuses an envelope the consuming ingress would acknowledge without executing. The ingress
    /// compares the delivered JSON's UTF-16 length against <see cref="AsyncResponseOptions.MaxInboundMessageChars"/>
    /// and drops what exceeds it (an oversized message never gets smaller, so redelivery would
    /// hot-loop). Without this check the publish would succeed, the caller would keep a flow id or a
    /// fire-and-forget "success", and the work would silently never run. Measured exactly — the same
    /// serialization the transports perform — but only when a cheap upper bound says it might
    /// matter, so the hot path of small jobs pays no extra serialization. Every envelope is
    /// measured as its largest re-published hop: a delayed one gains the remaining delay the
    /// worker executor stamps on an early delivery (<see cref="MaxRedelayHopGrowth"/>), and any
    /// job the durable-flow engine re-publishes as itself past a live holder's lease gains a due
    /// time (<see cref="MaxDueTimeStampGrowth"/>, or <see cref="MaxDueTimeWideningGrowth"/> for
    /// one that already had one) before that stamp. Measured only as published, one within a few
    /// characters of the limit would pass here and be dropped by the ingress on such a hop —
    /// for a flow's start or wake-up job, the only copy.
    /// </summary>
    /// <exception cref="WorkerJobTooLargeException">The serialized envelope exceeds the budget.</exception>
    protected void ThrowIfOverInboundBudget(WorkerJobEnvelope envelope)
    {
        if (_options?.Value.MaxInboundMessageChars is not { } limit)
            return;

        var hopGrowth = MaxRedelayHopGrowth + (envelope.NotBeforeUtc is null ? MaxDueTimeStampGrowth : MaxDueTimeWideningGrowth);
        if (TryEstimateUpperBound(envelope, out var upperBound) && upperBound + hopGrowth <= limit)
            return;

        var serialized = AsyncResponseJson.Serialize(envelope);
        if (serialized.Length + hopGrowth > limit)
            throw new WorkerJobTooLargeException(serialized.Length + hopGrowth, limit);
    }

    /// <summary>
    /// An upper bound on the envelope's serialized UTF-16 length that never undercounts: every
    /// string at its fully-escaped size, every scalar at a fixed allowance, fixed overhead for
    /// the property names and punctuation. Returns <c>false</c> when an argument is an arbitrary
    /// object whose size cannot be bounded without serializing it.
    /// </summary>
    internal static bool TryEstimateUpperBound(WorkerJobEnvelope envelope, out long upperBound)
    {
        long total = EnvelopeFixedOverhead;
        total += Escaped(envelope.CorrelationId) + Escaped(envelope.JobId);
        total += Escaped(envelope.TraceParent) + Escaped(envelope.TraceState);
        total += Escaped(envelope.Call.ServiceInterfaceFullName) + Escaped(envelope.Call.MethodName);

        if (envelope.ReplyTarget is { } target)
        {
            total += Escaped(target.Name) + Escaped(target.Transport) + Escaped(target.Address);
            // Null-tolerant, as a backstop: the accessor reads an inbound job's "Properties":null
            // back as an empty map. The worker executor pushes that target ambiently, so a null that
            // got through would fail every enqueue the handler makes (a flow's own wake-up included)
            // with a NullReferenceException here, on every delivery.
            if (target.Properties is { } properties)
            {
                foreach (var (key, value) in properties)
                    total += Escaped(key) + Escaped(value) + PerEntryOverhead;
            }
        }

        if (envelope.Context is { } context)
        {
            foreach (var (key, value) in context)
                total += Escaped(key) + Escaped(value) + PerEntryOverhead;
        }

        foreach (var param in envelope.Call.Params)
        {
            total += PerParamOverhead;
            switch (param.Value)
            {
                case null:
                    break;
                case string text:
                    total += Escaped(text);
                    break;
                case bool or byte or sbyte or short or ushort or int or uint or long or ulong
                    or float or double or decimal or char or Guid or DateTime or DateTimeOffset or TimeSpan:
                    total += ScalarOverhead;
                    break;
                default:
                    upperBound = 0;
                    return false;
            }
        }

        upperBound = total;
        return true;
    }

    private static long Escaped(string? value)
        => value is null ? 8 : (long)value.Length * MaxJsonEscapeFactor + 2;

    /// <summary>Returns <paramref name="correlationId"/>, or throws when it is blank or breaks the portable-id contract.</summary>
    protected static string ValidateCorrelationId(string correlationId)
    {
        CorrelationIdGuard.ThrowIfUnusable(correlationId);
        return correlationId;
    }

    /// <inheritdoc cref="IAsyncResponseBuilder.EnqueueWorkerAsync(ReflectionCallDto, CancellationToken)" />
    [RequiresUnreferencedCode("The descriptor names its target service and method as strings, resolved by reflection when the " +
                              "job executes; trimming may have removed them. Use the expression-based EnqueueWorkerAsync<TService> " +
                              "overloads, which root the service's public methods automatically.")]
    public Task EnqueueWorkerAsync(ReflectionCallDto work, CancellationToken cancellationToken = default)
        => EnqueueWorkerCoreAsync(work, TimeSpan.Zero, cancellationToken);

    /// <inheritdoc cref="IAsyncResponseBuilder.EnqueueWorkerAsync(ReflectionCallDto, TimeSpan, CancellationToken)" />
    [RequiresUnreferencedCode("The descriptor names its target service and method as strings, resolved by reflection when the " +
                              "job executes; trimming may have removed them. Use the expression-based EnqueueWorkerAsync<TService> " +
                              "overloads, which root the service's public methods automatically.")]
    public Task EnqueueWorkerAsync(ReflectionCallDto work, TimeSpan delay, CancellationToken cancellationToken = default)
        => EnqueueWorkerCoreAsync(work, delay, cancellationToken);

    // Shared by the annotation-free expression overloads (whose TService is rooted via
    // DynamicallyAccessedMembers) and the RequiresUnreferencedCode DTO overloads above.
    private async Task EnqueueWorkerCoreAsync(ReflectionCallDto work, TimeSpan delay, CancellationToken cancellationToken)
    {
        // A null or blank target name, a null Params, or a null entry would publish cleanly and then be
        // drop-acknowledged by the consumer's parse gate: the job would silently never run, and the
        // producer would see success. Refuse it here, in the caller's stack.
        ReflectionCallDtoGuard.ThrowIfMalformed(work, nameof(work));
        ValueTupleGuard.ThrowIfAnArgumentIsLost(work, nameof(work));
        cancellationToken.ThrowIfCancellationRequested();

        var activity = AsyncResponseDiagnostics.StartActivity(
            "asyncresponse.enqueue_worker",
            ActivityKind.Producer,
            AsyncResponseContext.CorrelationId);
        using var spanStop = AsyncResponseDiagnostics.StopOnExit(activity);
        AsyncResponseDiagnostics.SetWorker(activity, work);
        AsyncResponseDiagnostics.SetReplyTarget(activity, AsyncResponseContext.ReplyTarget);

        try
        {
            var transport = _workerTransport ?? throw new InvalidOperationException(
                "No IWorkerTransport is registered. Call .WithInMemoryTransport() for in-process execution, " +
                ".WithGooglePubSubTransport(...) for Google Pub/Sub, " +
                "or install another full AsyncResponse transport package.");

            // The portable-id contract, as at every public entry point (see CorrelationIdGuard). A
            // non-blank ambient id outside it would publish cleanly and then be drop-ACKed by the
            // consumer (WorkerJobExecutor rejects it and returns, by design — throwing there would
            // poison the queue): the job would silently never run, the producer would see success, and
            // any waiter would burn its full timeout. Thrown here, the caller can still fix it. A blank
            // id is left alone — that is a fire-and-forget job with no response to publish.
            var ambientCorrelationId = AsyncResponseContext.CorrelationId;
            if (!string.IsNullOrWhiteSpace(ambientCorrelationId))
                CorrelationIdGuard.ThrowIfUnusable(ambientCorrelationId);

            var envelope = new WorkerJobEnvelope
            {
                Call = work,
                CorrelationId = ambientCorrelationId,
                ReplyTarget = AsyncResponseContext.ReplyTarget,
                Context = _propagation?.Capture(),
                // Minted once, here, and carried by every later copy of this job (a broker
                // redelivery, a NotBeforeUtc re-publish hop): it is what lets a consumer tell the
                // broker redelivering a job whose handler is still running apart from a second,
                // independently enqueued job. Two enqueues never share one.
                JobId = Guid.NewGuid().ToString("N")
            };
            AsyncResponseDiagnostics.StampPublisher(envelope);

            if (delay <= TimeSpan.Zero)
            {
                ThrowIfOverInboundBudget(envelope);
                await transport.PublishAsync(envelope, cancellationToken).ConfigureAwait(false);
                return;
            }

            // Bounded like every persisted-deadline knob: the absolute due-time stamp below is
            // "now + delay", and an unbounded delay would pass here and overflow at the stamp.
            if (delay > AsyncResponseChannelOptions.MaxPersistenceTtl)
            {
                throw new ArgumentOutOfRangeException(
                    nameof(delay),
                    delay,
                    $"Worker-job delay must be at most {AsyncResponseChannelOptions.MaxPersistenceTtl.TotalDays:0} days.");
            }

            // MaxPublishDelay <= zero: the type implements the capability but the current
            // configuration cannot honor it (an SQS FIFO worker queue) — same guidance either way.
            if (transport is not IDelayedWorkerTransport delayedTransport
                || delayedTransport.MaxPublishDelay <= TimeSpan.Zero)
            {
                throw new InvalidOperationException(
                    $"The registered worker transport ({transport.GetType().Name}) does not support native delayed delivery " +
                    $"({nameof(IDelayedWorkerTransport)}) in its current configuration, so EnqueueWorkerAsync with a delay cannot be used. " +
                    "Register a delayed-capable transport (in-memory, Azure Service Bus, SQS, PostgreSQL, SQL Server, MongoDB), " +
                    "or — inside a durable flow — use IDurableFlowContext.DelayAsync followed by an immediate enqueue, " +
                    "which works on every transport.");
            }

            activity?.SetTag("asyncresponse.worker.delay_seconds", delay.TotalSeconds);

            // The absolute due time rides the envelope; the per-hop delay is clamped to the
            // transport's cap. An early delivery (a capped hop, broker imprecision) is re-published
            // by the worker-job executor for the remainder, so the due time holds end to end.
            envelope.NotBeforeUtc = (_timeProvider ?? TimeProvider.System).GetUtcNow().UtcDateTime.Add(delay);
            var hop = delay <= delayedTransport.MaxPublishDelay ? delay : delayedTransport.MaxPublishDelay;
            // After the due-time stamp: the check measures the envelope as it is published, plus
            // what a re-published hop adds.
            ThrowIfOverInboundBudget(envelope);
            await delayedTransport.PublishAsync(envelope, hop, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            AsyncResponseDiagnostics.SetError(activity, ex);
            throw;
        }
    }

    /// <inheritdoc cref="IAsyncResponseBuilder.EnqueueWorkerAsync{TService}(Expression{Action{TService}}, CancellationToken)" />
    public Task EnqueueWorkerAsync<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicMethods)] TService>(Expression<Action<TService>> work, CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        return EnqueueWorkerCoreAsync(CallbackExpressionConverter.ToReflectionCall(work), TimeSpan.Zero, cancellationToken);
    }

    /// <inheritdoc cref="IAsyncResponseBuilder.EnqueueWorkerAsync{TService}(Expression{Func{TService, Task}}, CancellationToken)" />
    public Task EnqueueWorkerAsync<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicMethods)] TService>(Expression<Func<TService, Task>> work, CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        return EnqueueWorkerCoreAsync(CallbackExpressionConverter.ToReflectionCall(work), TimeSpan.Zero, cancellationToken);
    }

    /// <inheritdoc cref="IAsyncResponseBuilder.EnqueueWorkerAsync{TService}(Expression{Func{TService, ValueTask}}, CancellationToken)" />
    public Task EnqueueWorkerAsync<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicMethods)] TService>(Expression<Func<TService, ValueTask>> work, CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        return EnqueueWorkerCoreAsync(CallbackExpressionConverter.ToReflectionCall(work), TimeSpan.Zero, cancellationToken);
    }

    /// <inheritdoc cref="IAsyncResponseBuilder.EnqueueWorkerAsync{TService}(Expression{Action{TService}}, TimeSpan, CancellationToken)" />
    public Task EnqueueWorkerAsync<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicMethods)] TService>(Expression<Action<TService>> work, TimeSpan delay, CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        return EnqueueWorkerCoreAsync(CallbackExpressionConverter.ToReflectionCall(work), delay, cancellationToken);
    }

    /// <inheritdoc cref="IAsyncResponseBuilder.EnqueueWorkerAsync{TService}(Expression{Func{TService, Task}}, TimeSpan, CancellationToken)" />
    public Task EnqueueWorkerAsync<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicMethods)] TService>(Expression<Func<TService, Task>> work, TimeSpan delay, CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        return EnqueueWorkerCoreAsync(CallbackExpressionConverter.ToReflectionCall(work), delay, cancellationToken);
    }

    /// <inheritdoc cref="IAsyncResponseBuilder.EnqueueWorkerAsync{TService}(Expression{Func{TService, ValueTask}}, TimeSpan, CancellationToken)" />
    public Task EnqueueWorkerAsync<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicMethods)] TService>(Expression<Func<TService, ValueTask>> work, TimeSpan delay, CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        return EnqueueWorkerCoreAsync(CallbackExpressionConverter.ToReflectionCall(work), delay, cancellationToken);
    }
}

/// <inheritdoc cref="IAsyncResponseBuilder"/>
internal sealed class AsyncResponseBuilder(
    IAsyncResponseSubscriber _subscriber,
    IWorkerTransport? workerTransport = null,
    IAsyncResponseReplyTargetProvider? replyTargetProvider = null,
    AsyncResponseContextPropagation? propagation = null,
    TimeProvider? timeProvider = null,
    IOptions<AsyncResponseOptions>? options = null)
    : AsyncResponseBuilderBase(workerTransport, replyTargetProvider, propagation, timeProvider, options),
        IAsyncResponseBuilder
{
    /// <inheritdoc />
    public IAsyncResponseAttachedBuilder<T> For<T>(string correlationId) where T : IAsyncResponsePayload
        => new AsyncResponseBuilder<T>(_subscriber, ReplyTargetProvider, ValidateCorrelationId(correlationId), Logger);

    /// <inheritdoc />
    /// <remarks>
    /// Generated, NOT stored ambiently: <c>For&lt;T&gt;()</c> is a synchronous call, so an
    /// ambient write here would stay in the caller's frame past the wait. A worker handler that
    /// awaits a nested <c>For&lt;X&gt;().WaitAsync(...)</c> would then enqueue its follow-up jobs (and
    /// resolve its <c>Placeholder.CorrelationId()</c> arguments) under the nested wait's finished
    /// id instead of its own request's. The trigger's scope makes the id ambient exactly where
    /// the outgoing request is built.
    /// </remarks>
    public IAsyncResponseTriggeredBuilder<T> For<T>() where T : IAsyncResponsePayload
        => new AsyncResponseBuilder<T>(_subscriber, ReplyTargetProvider, AsyncResponseContext.GenerateCorrelationId(), Logger);
}

/// <inheritdoc cref="IRecoverableAsyncResponseBuilder"/>
internal sealed class RecoverableAsyncResponseBuilder(
    IRecoverableAsyncResponseSubscriber _subscriber,
    IWorkerTransport? workerTransport = null,
    IAsyncResponseReplyTargetProvider? replyTargetProvider = null,
    AsyncResponseContextPropagation? propagation = null,
    TimeProvider? timeProvider = null,
    IOptions<AsyncResponseOptions>? options = null)
    : AsyncResponseBuilderBase(workerTransport, replyTargetProvider, propagation, timeProvider, options),
        IRecoverableAsyncResponseBuilder
{
    /// <inheritdoc />
    public IRecoverableAsyncResponseAttachedBuilder<T> For<T>(string correlationId) where T : IAsyncResponsePayload
        => new RecoverableAsyncResponseBuilder<T>(_subscriber, ReplyTargetProvider, ValidateCorrelationId(correlationId), Logger);

    /// <inheritdoc />
    /// <remarks>Generated, not stored ambiently — see <see cref="AsyncResponseBuilder.For{T}()"/>.</remarks>
    public IRecoverableAsyncResponseTriggeredBuilder<T> For<T>() where T : IAsyncResponsePayload
        => new RecoverableAsyncResponseBuilder<T>(_subscriber, ReplyTargetProvider, AsyncResponseContext.GenerateCorrelationId(), Logger);

    IAsyncResponseAttachedBuilder<T> IAsyncResponseBuilder.For<T>(string correlationId)
        => For<T>(correlationId);

    IAsyncResponseTriggeredBuilder<T> IAsyncResponseBuilder.For<T>()
        => For<T>();
}

/// <inheritdoc cref="IAsyncResponseAttachedBuilder{T}" />
internal class AsyncResponseBuilder<T> : IAsyncResponseAttachedBuilder<T>, IAsyncResponseTriggeredBuilder<T>
    where T : IAsyncResponsePayload
{
    private readonly IAsyncResponseSubscriber _subscriber;
    private readonly IAsyncResponseReplyTargetProvider? _replyTargetProvider;
    private readonly ILogger? _logger;
    protected readonly string _correlationId;
    protected Func<T, ValueTask<bool>>? _completionPredicate;
    protected TimeSpan? _timeout;
    private bool _useReplyTarget;
    private string? _replyTargetName;
    private AsyncResponseReplyTarget? _replyTarget;
    private int _consumed;

    internal AsyncResponseBuilder(
        IAsyncResponseSubscriber subscriber,
        IAsyncResponseReplyTargetProvider? replyTargetProvider,
        string correlationId,
        ILogger? logger = null)
    {
        _subscriber = subscriber;
        _replyTargetProvider = replyTargetProvider;
        _correlationId = correlationId;
        _logger = logger;
    }

    /// <inheritdoc />
    public IAsyncResponseAttachedBuilder<T> WithTimeout(TimeSpan timeout)
    {
        if (timeout <= TimeSpan.Zero)
            throw new ArgumentOutOfRangeException(nameof(timeout), "Timeout must be greater than zero.");

        _timeout = timeout;
        return this;
    }

    /// <inheritdoc />
    public IAsyncResponseAttachedBuilder<T> WithReplyTarget()
    {
        _useReplyTarget = true;
        _replyTargetName = null;
        _replyTarget = null;
        return this;
    }

    /// <inheritdoc />
    public IAsyncResponseAttachedBuilder<T> WithReplyTarget(string name)
    {
        _useReplyTarget = true;
        _replyTargetName = !string.IsNullOrWhiteSpace(name)
            ? name
            : throw new ArgumentException("Reply target name cannot be null or whitespace.", nameof(name));
        _replyTarget = null;
        return this;
    }

    /// <inheritdoc />
    public IAsyncResponseAttachedBuilder<T> WithReplyTarget(AsyncResponseReplyTarget replyTarget)
    {
        ArgumentNullException.ThrowIfNull(replyTarget);
        ValidateReplyTarget(replyTarget);

        _useReplyTarget = true;
        _replyTargetName = null;
        _replyTarget = replyTarget;
        return this;
    }

    /// <inheritdoc />
    public IAsyncResponseAttachedBuilder<T> Until(Func<T, bool> predicate)
    {
        _completionPredicate = predicate != null
            ? payload => new ValueTask<bool>(predicate(payload))
            : throw new ArgumentNullException(nameof(predicate));
        return this;
    }

    /// <inheritdoc />
    public IAsyncResponseAttachedBuilder<T> Until(Func<T, Task<bool>> predicate)
    {
        _completionPredicate = predicate != null
            ? payload => new ValueTask<bool>(predicate(payload))
            : throw new ArgumentNullException(nameof(predicate));
        return this;
    }

    /// <inheritdoc cref="IAsyncResponseAttachedBuilder{T}.WaitAsync" />
    public Task<T> WaitAsync()
        => WaitCoreAsync((Func<AsyncResponseRequestContext, Task>?)null);

    /// <inheritdoc cref="IAsyncResponseTriggeredBuilder{T}.WaitAsync(Func{AsyncResponseRequestContext, Task})" />
    public Task<T> WaitAsync(Func<AsyncResponseRequestContext, Task> trigger)
    {
        ArgumentNullException.ThrowIfNull(trigger);
        return WaitCoreAsync(trigger);
    }

    /// <summary>Creates the requested resource.</summary>
    protected virtual Task<IAsyncResponseWaiter<T>> CreateWaiterAsync()
        => _subscriber.CreateResponseWaiter<T>(_correlationId, _completionPredicate, _timeout);

    private async Task<T> WaitCoreAsync(Func<AsyncResponseRequestContext, Task>? trigger)
    {
        // Builders are single-use: reuse would re-register the SAME correlation id and re-fire
        // the trigger — exactly the double-send the attached/triggered split exists to prevent.
        if (Interlocked.Exchange(ref _consumed, 1) != 0)
        {
            throw new InvalidOperationException(
                "This async-response builder has already been awaited. Builders are single-use — " +
                "call For<T>() again so every wait gets its own correlation id and registration.");
        }

        // Before the waiter: resolution needs nothing from it, and with the waiter first a missing
        // provider or a bad target name would subscribe and persist a recovery row only to throw and
        // tear both down again — durable writes on every failed call.
        var replyTarget = ResolveReplyTarget();

        // A recovery callback that waits here lets the delivery it runs in go on with the next response meanwhile.
        var callback = RecoveryCallbackScope.Current;
        var waits = false;
        try
        {
            Task<T> response;
            ExceptionDispatchInfo? triggerFailure = null;
            await using (var waiter = await CreateWaiterAsync().ConfigureAwait(false))
            {
                response = waiter.ResponseTask;

                // Subscribe-before-send by construction: the trigger runs only once the subscription and
                // the recovery state exist, so the first response can never race the registration.
                if (trigger != null)
                {
                    try
                    {
                        using var contextScope = AsyncResponseContext.PushContext(_correlationId, replyTarget);
                        await trigger(new AsyncResponseRequestContext(_correlationId, replyTarget)).ConfigureAwait(false);
                    }
                    catch (Exception ex)
                    {
                        triggerFailure = ExceptionDispatchInfo.Capture(ex);
                    }
                }

                if (triggerFailure is null)
                {
                    // With the response here already there is no wait, and no place to lose over it.
                    if (callback is not null && !response.IsCompleted)
                    {
                        callback.BeginWait(_correlationId);
                        waits = true;
                    }

                    return await response.ConfigureAwait(false);
                }
            }

            return ResponseInSpiteOf(triggerFailure, response);
        }
        finally
        {
            if (waits)
                await callback!.EndWaitAsync().ConfigureAwait(false);
        }
    }

    /// <summary>
    /// What a wait whose trigger has failed ends with. Its disposal has torn down the subscription and the recovery state and has
    /// settled <paramref name="response"/>. As a rule nothing has come, because the operation never started, and the caller gets
    /// the trigger's exception. But the remote system may have done its work within the call, and only the reply to that call was lost. Its
    /// response is returned then: it exists nowhere else, and without it the caller would do the operation once more.
    /// </summary>
    private T ResponseInSpiteOf(ExceptionDispatchInfo triggerFailure, Task<T> response)
    {
        if (response.IsCompletedSuccessfully)
        {
            SafeLog.Try((Logger: _logger, Error: triggerFailure.SourceException, CorrelationId: _correlationId), static state => state.Logger?.LogWarning(
                state.Error,
                "The trigger of the wait for correlationId {CorrelationId} failed, but the response had come by then: the remote system has done the work. The response is returned, and the trigger's exception ends here.",
                state.CorrelationId));
            return response.Result;
        }

        // The remote system has refused, or the wait has timed out while the trigger ran. Read here, or nobody would ever learn of it
        // but the application's handler for unobserved exceptions.
        if (response.Exception is { } failure)
        {
            SafeLog.Try((Logger: _logger, Error: new AggregateException(failure.InnerException ?? failure, triggerFailure.SourceException), CorrelationId: _correlationId), static state => state.Logger?.LogWarning(
                state.Error,
                "The wait for correlationId {CorrelationId} had failed before its trigger did. The caller gets the trigger's exception; the first one here is what ended the wait.",
                state.CorrelationId));
        }

        triggerFailure.Throw();
        throw triggerFailure.SourceException; // never reached
    }

    private AsyncResponseReplyTarget? ResolveReplyTarget()
    {
        if (!_useReplyTarget)
            return null;

        var replyTarget = _replyTarget
            ?? (_replyTargetProvider ?? throw new InvalidOperationException(
                "No async-response reply target provider is registered. Register a transport package " +
                "that provides reply targets, such as .WithGooglePubSubTransport(...), or pass an " +
                "explicit AsyncResponseReplyTarget to .WithReplyTarget(...)."))
            .GetReplyTarget(_replyTargetName);

        ValidateReplyTarget(replyTarget);
        return replyTarget;
    }

    private static void ValidateReplyTarget(AsyncResponseReplyTarget replyTarget)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(replyTarget.Name);
        ArgumentException.ThrowIfNullOrWhiteSpace(replyTarget.Transport);
        ArgumentException.ThrowIfNullOrWhiteSpace(replyTarget.Address);
    }

    // -----------------------------------------------------------------------------------------
    // IAsyncResponseTriggeredBuilder<T> — the builder handed out by For<T>() (generated
    // correlation id). Same shared state and behavior; only the static return type differs, so
    // the trigger-required WaitAsync terminal is preserved through the fluent chain. The public
    // WaitAsync(Func<AsyncResponseRequestContext, Task>) overload above satisfies its terminal.

    IAsyncResponseTriggeredBuilder<T> IAsyncResponseTriggeredBuilder<T>.WithTimeout(TimeSpan timeout)
    {
        WithTimeout(timeout);
        return this;
    }

    IAsyncResponseTriggeredBuilder<T> IAsyncResponseTriggeredBuilder<T>.WithReplyTarget()
    {
        WithReplyTarget();
        return this;
    }

    IAsyncResponseTriggeredBuilder<T> IAsyncResponseTriggeredBuilder<T>.WithReplyTarget(string name)
    {
        WithReplyTarget(name);
        return this;
    }

    IAsyncResponseTriggeredBuilder<T> IAsyncResponseTriggeredBuilder<T>.WithReplyTarget(AsyncResponseReplyTarget replyTarget)
    {
        WithReplyTarget(replyTarget);
        return this;
    }

    IAsyncResponseTriggeredBuilder<T> IAsyncResponseTriggeredBuilder<T>.Until(Func<T, bool> predicate)
    {
        Until(predicate);
        return this;
    }

    IAsyncResponseTriggeredBuilder<T> IAsyncResponseTriggeredBuilder<T>.Until(Func<T, Task<bool>> predicate)
    {
        Until(predicate);
        return this;
    }
}

/// <inheritdoc cref="IRecoverableAsyncResponseAttachedBuilder{T}" />
internal sealed class RecoverableAsyncResponseBuilder<T> :
    AsyncResponseBuilder<T>,
    IRecoverableAsyncResponseAttachedBuilder<T>,
    IRecoverableAsyncResponseTriggeredBuilder<T>
    where T : IAsyncResponsePayload
{
    private readonly IRecoverableAsyncResponseSubscriber _subscriber;
    private ReflectionCallDto? _resumeCallback;
    private ReflectionCallDto? _failureCallback;

    internal RecoverableAsyncResponseBuilder(
        IRecoverableAsyncResponseSubscriber subscriber,
        IAsyncResponseReplyTargetProvider? replyTargetProvider,
        string correlationId,
        ILogger? logger = null)
        : base(subscriber, replyTargetProvider, correlationId, logger)
    {
        _subscriber = subscriber;
    }

    /// <summary>Creates the requested resource.</summary>
    protected override Task<IAsyncResponseWaiter<T>> CreateWaiterAsync()
        => _subscriber.CreateRecoverableResponseWaiter<T>(
            _correlationId,
            _resumeCallback,
            _failureCallback,
            _completionPredicate,
            _timeout);

    // Validated at registration, like the expression overloads' binding check: a malformed
    // descriptor persisted into the recovery row can never be invoked when the response arrives.
    private void SetResumeCallback(ReflectionCallDto callback, bool callerOwned = false)
    {
        ReflectionCallDtoGuard.ThrowIfMalformed(callback, nameof(callback));
        ValueTupleGuard.ThrowIfAnArgumentIsLost(callback, nameof(callback));
        _resumeCallback = callerOwned ? CopyOf(callback) : callback;
    }

    private void SetFailureCallback(ReflectionCallDto callback, bool callerOwned = false)
    {
        ReflectionCallDtoGuard.ThrowIfMalformed(callback, nameof(callback));
        ValueTupleGuard.ThrowIfAnArgumentIsLost(callback, nameof(callback));
        _failureCallback = callerOwned ? CopyOf(callback) : callback;
    }

    // A descriptor the CALLER handed in is copied — the descriptor, its Params array and each
    // CallbackParam — because the in-memory recovery store keeps what it is given by reference
    // (a durable store serializes it at save). Without the copy, a caller that reuses one template
    // and sets Params[0].Value before each registration would leave every in-memory registration
    // aliasing that one object, and each late response would resume with the LAST value, on that
    // store and no other. The expression overloads build a fresh descriptor nothing else holds, so
    // they (and the flow engine) skip the copy.
    private static ReflectionCallDto CopyOf(ReflectionCallDto callback) => new()
    {
        ServiceInterfaceFullName = callback.ServiceInterfaceFullName,
        MethodName = callback.MethodName,
        Params = Array.ConvertAll(callback.Params, static parameter => new CallbackParam
        {
            Placeholder = parameter.Placeholder,
            Value = parameter.Value
        })
    };

    [RequiresUnreferencedCode("The callback names its target service and method as strings, resolved by reflection when it fires after a " +
                              "subscriber loss; trimming may have removed them. Use the expression-based overload, which roots the service's " +
                              "public methods automatically.")]
    IRecoverableAsyncResponseAttachedBuilder<T> IRecoverableAsyncResponseAttachedBuilder<T>.OnLostSubscriberResume(ReflectionCallDto callback)
    {
        SetResumeCallback(callback, callerOwned: true);
        return this;
    }

    IRecoverableAsyncResponseAttachedBuilder<T> IRecoverableAsyncResponseAttachedBuilder<T>.OnLostSubscriberResume<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicMethods)] TService>(Expression<Func<TService, Task>> callback)
    {
        SetResumeCallback(CallbackExpressionConverter.ToReflectionCall(callback));
        return this;
    }

    [RequiresUnreferencedCode("The callback names its target service and method as strings, resolved by reflection when it fires after a " +
                              "subscriber loss; trimming may have removed them. Use the expression-based overload, which roots the service's " +
                              "public methods automatically.")]
    IRecoverableAsyncResponseAttachedBuilder<T> IRecoverableAsyncResponseAttachedBuilder<T>.OnLostSubscriberFailure(ReflectionCallDto callback)
    {
        SetFailureCallback(callback, callerOwned: true);
        return this;
    }

    IRecoverableAsyncResponseAttachedBuilder<T> IRecoverableAsyncResponseAttachedBuilder<T>.OnLostSubscriberFailure<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicMethods)] TService>(Expression<Func<TService, Task>> callback)
    {
        SetFailureCallback(CallbackExpressionConverter.ToReflectionCall(callback));
        return this;
    }

    IRecoverableAsyncResponseAttachedBuilder<T> IRecoverableAsyncResponseAttachedBuilder<T>.WithTimeout(TimeSpan timeout)
    {
        WithTimeout(timeout);
        return this;
    }

    IRecoverableAsyncResponseAttachedBuilder<T> IRecoverableAsyncResponseAttachedBuilder<T>.WithReplyTarget()
    {
        WithReplyTarget();
        return this;
    }

    IRecoverableAsyncResponseAttachedBuilder<T> IRecoverableAsyncResponseAttachedBuilder<T>.WithReplyTarget(string name)
    {
        WithReplyTarget(name);
        return this;
    }

    IRecoverableAsyncResponseAttachedBuilder<T> IRecoverableAsyncResponseAttachedBuilder<T>.WithReplyTarget(AsyncResponseReplyTarget replyTarget)
    {
        WithReplyTarget(replyTarget);
        return this;
    }

    IRecoverableAsyncResponseAttachedBuilder<T> IRecoverableAsyncResponseAttachedBuilder<T>.Until(Func<T, bool> predicate)
    {
        Until(predicate);
        return this;
    }

    IRecoverableAsyncResponseAttachedBuilder<T> IRecoverableAsyncResponseAttachedBuilder<T>.Until(Func<T, Task<bool>> predicate)
    {
        Until(predicate);
        return this;
    }

    [RequiresUnreferencedCode("The callback names its target service and method as strings, resolved by reflection when it fires after a " +
                              "subscriber loss; trimming may have removed them. Use the expression-based overload, which roots the service's " +
                              "public methods automatically.")]
    IRecoverableAsyncResponseTriggeredBuilder<T> IRecoverableAsyncResponseTriggeredBuilder<T>.OnLostSubscriberResume(ReflectionCallDto callback)
    {
        SetResumeCallback(callback, callerOwned: true);
        return this;
    }

    IRecoverableAsyncResponseTriggeredBuilder<T> IRecoverableAsyncResponseTriggeredBuilder<T>.OnLostSubscriberResume<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicMethods)] TService>(Expression<Func<TService, Task>> callback)
    {
        SetResumeCallback(CallbackExpressionConverter.ToReflectionCall(callback));
        return this;
    }

    [RequiresUnreferencedCode("The callback names its target service and method as strings, resolved by reflection when it fires after a " +
                              "subscriber loss; trimming may have removed them. Use the expression-based overload, which roots the service's " +
                              "public methods automatically.")]
    IRecoverableAsyncResponseTriggeredBuilder<T> IRecoverableAsyncResponseTriggeredBuilder<T>.OnLostSubscriberFailure(ReflectionCallDto callback)
    {
        SetFailureCallback(callback, callerOwned: true);
        return this;
    }

    IRecoverableAsyncResponseTriggeredBuilder<T> IRecoverableAsyncResponseTriggeredBuilder<T>.OnLostSubscriberFailure<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicMethods)] TService>(Expression<Func<TService, Task>> callback)
    {
        SetFailureCallback(CallbackExpressionConverter.ToReflectionCall(callback));
        return this;
    }

    IRecoverableAsyncResponseTriggeredBuilder<T> IRecoverableAsyncResponseTriggeredBuilder<T>.WithTimeout(TimeSpan timeout)
    {
        WithTimeout(timeout);
        return this;
    }

    IRecoverableAsyncResponseTriggeredBuilder<T> IRecoverableAsyncResponseTriggeredBuilder<T>.WithReplyTarget()
    {
        WithReplyTarget();
        return this;
    }

    IRecoverableAsyncResponseTriggeredBuilder<T> IRecoverableAsyncResponseTriggeredBuilder<T>.WithReplyTarget(string name)
    {
        WithReplyTarget(name);
        return this;
    }

    IRecoverableAsyncResponseTriggeredBuilder<T> IRecoverableAsyncResponseTriggeredBuilder<T>.WithReplyTarget(AsyncResponseReplyTarget replyTarget)
    {
        WithReplyTarget(replyTarget);
        return this;
    }

    IRecoverableAsyncResponseTriggeredBuilder<T> IRecoverableAsyncResponseTriggeredBuilder<T>.Until(Func<T, bool> predicate)
    {
        Until(predicate);
        return this;
    }

    IRecoverableAsyncResponseTriggeredBuilder<T> IRecoverableAsyncResponseTriggeredBuilder<T>.Until(Func<T, Task<bool>> predicate)
    {
        Until(predicate);
        return this;
    }
}
