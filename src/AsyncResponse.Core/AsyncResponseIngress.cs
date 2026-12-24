using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using System.Diagnostics;

namespace AsyncResponse;

/// <summary>
/// Transport-neutral ingress implementation. Broker/webhook adapters can feed response payloads
/// and worker-job envelopes into this service without depending on a specific response channel.
/// </summary>
internal sealed class AsyncResponseIngress(
    IRawAsyncResponsePublisher _rawPublisher,
    IAsyncResponsePublisher _publisher,
    WorkerJobExecutor _workerJobExecutor,
    AsyncResponseContextPropagation _propagation,
    ILogger<AsyncResponseIngress> _logger,
    TimeProvider? _timeProvider = null,
    IAsyncResponseCallbackAuthorizer? _authorizer = null,
    Microsoft.Extensions.Options.IOptions<AsyncResponseOptions>? _options = null) : IAsyncResponseIngress
{
    /// <summary>The ingress over the services of <paramref name="provider"/>. It names a missing channel itself (see <c>AddAsyncResponse</c>).</summary>
    public static AsyncResponseIngress Create(IServiceProvider provider) => new(
        provider.GetService<IRawAsyncResponsePublisher>()
            ?? throw new InvalidOperationException(AsyncResponseStartupValidator.NoChannelGuidance),
        provider.GetRequiredService<IAsyncResponsePublisher>(),
        provider.GetRequiredService<WorkerJobExecutor>(),
        provider.GetRequiredService<AsyncResponseContextPropagation>(),
        provider.GetRequiredService<ILogger<AsyncResponseIngress>>(),
        provider.GetService<TimeProvider>(),
        provider.GetService<IAsyncResponseCallbackAuthorizer>(),
        provider.GetService<Microsoft.Extensions.Options.IOptions<AsyncResponseOptions>>());

    /// <inheritdoc />
    public bool IsOverInboundBudget(string messageJson)
        => _options?.Value.MaxInboundMessageChars is { } limit
           && messageJson is not null
           && messageJson.Length > limit;

    /// <summary>
    /// Enforces <see cref="AsyncResponseOptions.MaxInboundMessageChars"/>. Returns <c>true</c> when
    /// the message was rejected, in which case the caller returns cleanly and the transport acks —
    /// see the option's remarks for why an oversized message is dropped rather than redelivered.
    /// Only the LENGTH is logged, never a prefix: an oversized body is still a body.
    /// <para>
    /// The drop is decided and recorded before it is logged, and the log line cannot escape (see
    /// <see cref="SafeLog"/>): a logging provider that throws would turn the deliberate acknowledge
    /// into an exception, and the transport would redeliver the message forever — the loop this
    /// drop-and-ack exists to prevent. The same holds for every drop path below.
    /// </para>
    /// </summary>
    private bool RejectIfOversized(string messageJson, string route, Activity? activity)
    {
        if (!IsOverInboundBudget(messageJson))
            return false;

        var limit = _options!.Value.MaxInboundMessageChars!.Value;

        AsyncResponseDiagnostics.SetError(
            activity,
            "oversized_message",
            $"Inbound {route} message exceeds the configured size budget of {limit} UTF-16 code units.");
        AsyncResponseDiagnostics.RecordOversizedInboundMessage(route);
        SafeLog.Try((Logger: _logger, Route: route, messageJson.Length, Limit: limit), static state => state.Logger.LogError(
            "Ingress received an oversized {Route} message and acknowledged it without dispatch: {PayloadLength} UTF-16 code units exceeds the configured {Limit}.",
            state.Route,
            state.Length,
            state.Limit));
        return true;
    }

    /// <summary>Handles the delivered message.</summary>
    public async Task HandleResponseMessageAsync(string messageJson, string? correlationId)
    {
        var activity = AsyncResponseDiagnostics.StartActivity(
            "asyncresponse.ingress.response",
            ActivityKind.Consumer,
            correlationId);
        using var spanStop = AsyncResponseDiagnostics.StopOnExit(activity);

        // An id extracted from an untrusted broker message is unroutable in two ways — missing
        // outright, or present but outside the portable contract (over-long, or space-padded, which
        // a relational store treats as the SAME key as the trimmed form while the library compares
        // ids ordinally, so storing a payload under it could surface it at another conversation's
        // waiter). Here they get one answer, which is the OPPOSITE of the answer a public publisher
        // gives: deliberately acknowledged, not thrown, because the message can never route and
        // redelivery would retry it forever (RabbitMQ's default MaxDeliveryAttempts = 0 has no cap)
        // or burn dead-letter attempts on brokers that do. Error-level log + counter make the drop
        // loud — every occurrence is a producer-side contract violation. The ACTIVITY carries the
        // routing context (trace id, the id as extracted); nothing about the body is logged, not
        // even a hash of it — see the note on payload metadata below.
        if (RejectIfOversized(messageJson, "response", activity))
            return;

        if (CorrelationIdGuard.IsUnroutable(correlationId, out var unroutable))
        {
            AsyncResponseDiagnostics.SetError(activity, unroutable.ErrorType, $"Inbound response message has an unusable correlation id: {unroutable.Description}.");
            AsyncResponseDiagnostics.RecordUnroutableResponse();
            SafeLog.Try((Logger: _logger, Reason: unroutable.Description, messageJson.Length), static state => state.Logger.LogError(
                "Ingress received a response message with an unusable correlation id ({UnroutableReason}); it cannot be routed and is acknowledged without dispatch. Payload: {PayloadLength} UTF-16 code units.",
                state.Reason,
                state.Length));
            return;
        }

        try
        {
            // Correlation id and size, and deliberately nothing derived from the CONTENT. A hash
            // prefix looks like harmless metadata but is a content oracle: it is deterministic, so
            // equal payloads are visibly equal across messages and hosts, and a low-entropy payload
            // (a status enum, a small id, a boolean result) can be confirmed outright by hashing
            // the guesses. Trace and correlation ids already tie an entry to its conversation.
            // Guarded: inside this try, a provider that throws would be escalated as the RESPONSE's
            // failure and fault the waiter with the logger's exception.
            SafeLog.Try((Logger: _logger, CorrelationId: correlationId, messageJson.Length), static state => state.Logger.LogDebug(
                "Ingress received an inbound response message for {CorrelationId}. Payload: {PayloadLength} UTF-16 code units.",
                state.CorrelationId,
                state.Length));

            // Up to four tries within about two seconds. Repeated is what time can mend: a channel or a
            // recovery store that is out of reach, a lookup that could not be confirmed, a resume callback
            // whose dependency is away. The dispatcher calls a resume callback once per publish and says so
            // (Attempts is 1). The registrations it has served are gone from the store by then, so the next
            // try reaches only the ones that failed, or a waiter that is back.
            //
            // The pauses count even where a repetition cannot help, as with registrations that only a newer
            // build can read: they pace the redelivery. A broker that hands a message back at once spends all
            // its attempts within milliseconds otherwise, or loops at full speed if it has no limit.
            //
            // Not repeated is what ends the same way every time (a body that cannot be parsed, a callback
            // that can never be wired up), a failure callback that has had its attempts in the dispatcher
            // already, and a cancellation of the publish itself, which is no failure. A callback that ends in
            // a cancellation has failed (an HTTP client's timeout is one) and comes as the dispatcher's
            // exception, like any other.
            await AsyncResponseRetry.ExecuteAsync(
                async _ =>
                {
                    await _rawPublisher.SetRawResponseJson(messageJson, correlationId).ConfigureAwait(false);
                    return true;
                },
                isTransient: static ex => ex is RecoveryCallbackFailedException { Attempts: 1 }
                                          || (ex is not (System.Text.Json.JsonException or InvalidDataException or OperationCanceledException or RecoveryCallbackFailedException)
                                              && !LostSubscriberCallbackDispatcher.IsPermanentCallbackFailure(ex)),
                maxAttempts: 4,
                baseDelay: TimeSpan.FromMilliseconds(250),
                maxDelay: TimeSpan.FromSeconds(2),
                CancellationToken.None,
                _timeProvider).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is not (OperationCanceledException or RecoveryCallbackFailedException or RecoveryStateUnreadableException or RecoveryStateUnconfirmedException)
                                   && !ChannelOutage.IsMarked(ex))
        {
            // The waiter is told that its response has failed. The filter leaves out what must go back to the
            // transport instead, to be delivered again:
            // - A recovery callback that failed. This would call the failure callback for a response that may
            //   be a success, or call the one that has just given up once more.
            // - Registrations that cannot be read, or not for certain. The dispatch below asks the same
            //   question, and where the answer has just come back it would fail the waiter, or run the failure
            //   callback, with a lookup's error for a response that the worker has produced.
            // - A channel that is out of reach (ChannelOutage). This is one more publish into it, and one that
            //   gets through just as it comes back would do the same.
            // A resume callback that can never be wired up does not get here either. The dispatcher settles it
            // on its own registration, because this answer goes to every registration of the id.
            //
            // Guarded: a logging provider that throws must not keep the waiter from being told.
            SafeLog.Try((Logger: _logger, Error: ex), static state => state.Logger.LogError(state.Error, "Ingress failed to process the inbound response message."));
            AsyncResponseDiagnostics.SetError(activity, ex);
            try
            {
                await _publisher.SetException(ex, correlationId).ConfigureAwait(false);
            }
            catch (Exception innerEx)
            {
                SafeLog.Try((Logger: _logger, Error: innerEx, Original: AsyncResponseDiagnostics.SafeDescription(ex, ex.GetType().Name)), static state => state.Logger.LogError(
                    state.Error, "Ingress failed to publish the exception for the inbound message (original error: {OriginalError}).", state.Original));

                // Both the publish and the SetException escalation failed, so returning normally
                // would ack a response that now exists nowhere. Propagate instead: the transport's
                // redelivery/dead-letter policy retries the whole pipeline, and the recovery
                // registration stays valid for the redelivered attempt.
                throw;
            }
        }
    }

    /// <summary>Handles the delivered message.</summary>
    public async Task HandleWorkerMessageAsync(string messageJson)
    {
        var activity = AsyncResponseDiagnostics.StartActivity(
            "asyncresponse.ingress.worker",
            ActivityKind.Consumer);
        using var spanStop = AsyncResponseDiagnostics.StopOnExit(activity);

        // Before the parse, so an oversized envelope never becomes a DOM.
        if (RejectIfOversized(messageJson, "worker", activity))
            return;

        WorkerJobEnvelope job;
        try
        {
            // The envelope is the WORST thing in the library to log whole: it carries the job's
            // arguments and whatever the context propagators captured (tenant, auth, trace baggage).
            // Size only, so a message that fails to even parse still leaves a trace, then the
            // routing metadata once it has been read. Guarded: a provider that throws would escape
            // the parse filter below, and the job would be redelivered without ever running.
            SafeLog.Try((Logger: _logger, messageJson.Length), static state => state.Logger.LogDebug(
                "Ingress received a worker job. Payload: {PayloadLength} UTF-16 code units.", state.Length));

            job = JsonSafety.SafeDeserialize<WorkerJobEnvelope>(messageJson)
                ?? throw new InvalidDataException("Worker message deserialized to null.");

            // `required` on WorkerJobEnvelope.Call enforces presence on the wire, not non-null:
            // an explicit "call": null parses successfully yet can never be executed, so it is
            // the same producer-side contract violation as an unparseable envelope.
            if (job.Call is null)
                throw new InvalidDataException("Worker envelope carries a null call description.");

            // Same mechanism one level down: ReflectionCallDto's members are `required` too, so an
            // explicit "params": null (or a null element, or a null or blank target name) parses
            // yet can never resolve to a callback — it must take this drop-and-ack route, not
            // escape as an ArgumentNullException the transport would redeliver forever. The shape
            // rule is shared with the producer and the recovery dispatcher (ReflectionCallDtoGuard).
            if (ReflectionCallDtoGuard.FindDefect(job.Call) is { } defect)
                throw new InvalidDataException($"Worker envelope carries a malformed call description: {defect}.");

            // And beside the call: the reply target's members are `required` strings with the same
            // presence-only guarantee, and the executor validates them the moment it pushes the
            // job's context (whitespace-inclusive, exactly this rule). That is outside this filter:
            // a null or blank member would throw there on every delivery and be redelivered
            // forever. A null Properties map carries no data: the reply target's init accessor
            // reads it back as an empty map, so a handler never sees null there.
            if (job.ReplyTarget is { } replyTarget
                && (string.IsNullOrWhiteSpace(replyTarget.Name)
                    || string.IsNullOrWhiteSpace(replyTarget.Transport)
                    || string.IsNullOrWhiteSpace(replyTarget.Address)))
            {
                throw new InvalidDataException("Worker envelope carries a reply target with a null or blank member.");
            }
        }
        catch (Exception ex) when (ex is InvalidDataException or System.Text.Json.JsonException)
        {
            // An envelope NO build can ever parse, which is the same class the response path above
            // acknowledges rather than throws — and for the same reason: redelivery would retry it
            // forever (RabbitMQ's default MaxDeliveryAttempts = 0 has no cap) or burn dead-letter
            // attempts on brokers that do. Error log + counter make the drop loud; every occurrence
            // is a producer-side contract violation.
            //
            // This filter must cover ONLY the parse above: the job body can throw the same
            // exception types (a durable flow deserializing a persisted input, a handler parsing a
            // third-party response), and those must propagate below for the transport to
            // redeliver/dead-letter instead of being acknowledged away as a malformed envelope.
            //
            // Deliberately NOT the unsupported-schema rejection, which stays a throw: that envelope
            // is well-formed and a NEWER build can read it, so refusing lets it reach one instead
            // of being acknowledged away mid-rolling-deploy. A newer schema need not have this
            // build's shape, though, and then it fails the parse above before the executor ever
            // sees its version — so the version is looked for here, and gets the same answer.
            AsyncResponseDiagnostics.SetError(activity, ex);
            AsyncResponseDiagnostics.RecordWorkerOutcome("rejected");
            if (UnsupportedSchemaVersion(messageJson) is { } schemaVersion)
            {
                SafeLog.Try((Logger: _logger, SchemaVersion: schemaVersion, messageJson.Length), static state => state.Logger.LogWarning(
                    "Ingress received a worker envelope with unsupported schema version {SchemaVersion} (current: {Current}); rejecting it. Payload: {PayloadLength} UTF-16 code units.",
                    state.SchemaVersion, WorkerJobEnvelopeSchema.Current, state.Length));
                throw new InvalidOperationException(
                    $"Worker job schema version {schemaVersion} is not supported by this build " +
                    $"(current: {WorkerJobEnvelopeSchema.Current}) and cannot be executed safely.");
            }

            SafeLog.Try((Logger: _logger, Error: ex, messageJson.Length), static state => state.Logger.LogError(
                state.Error,
                "Ingress received a worker envelope it cannot parse; it can never be executed and is acknowledged without dispatch. Payload: {PayloadLength} UTF-16 code units.",
                state.Length));
            return;
        }

        try
        {
            AsyncResponseDiagnostics.SetCorrelationId(activity, job.CorrelationId);
            AsyncResponseDiagnostics.SetReplyTarget(activity, job.ReplyTarget);
            AsyncResponseDiagnostics.SetWorker(activity, job.Call);

            // Stream-written text, logged before anything has validated or authorized it: the names
            // go through the same bounded, escaped quoting as every other persisted name, and the
            // correlation id through the escaped excerpt (it is checked against the portable-id
            // contract only later, by the executor). An ordinary value is shown unchanged; CR/LF or
            // megabytes of text cannot forge or flood the log line. Guarded: a provider that throws
            // would fail the job before it ever runs.
            SafeLog.Try((Logger: _logger, Job: job), static state =>
            {
                if (state.Logger.IsEnabled(LogLevel.Debug))
                {
                    state.Logger.LogDebug(
                        "Ingress worker job for {CorrelationId} targets {Service}.{Method}.",
                        state.Job.CorrelationId is null ? null : DiagnosticText.EscapedExcerpt(state.Job.CorrelationId, AsyncResponseChannelOptions.MaxCorrelationIdLength),
                        AsyncResponseTypeResolution.DescribeForDiagnostics(state.Job.Call.ServiceInterfaceFullName),
                        DiagnosticText.EscapedExcerpt(state.Job.Call.MethodName, 256));
                }
            });

            // Authorize the target while the envelope is still inert data — BEFORE its propagated
            // context is restored. Both halves of this envelope are attacker-controlled to anyone
            // who can write to the worker transport: Call names the method to run, Context names
            // the ambient identity to run it under. With Context restored first, a custom
            // authorizer that consults ambient tenant/principal state would be handed the message's
            // own answer to the question it is being asked. ReflectionExtensions.InvokeAsync
            // re-checks downstream; this is the ordering, not the only gate.
            try
            {
                ReflectionExtensions.ThrowIfNotAuthorized(
                    _authorizer,
                    job.Call.ServiceInterfaceFullName ?? string.Empty,
                    job.Call.MethodName ?? string.Empty);
            }
            catch (CallbackTargetUnresolvableException)
            {
                // Refused without dispatching: counted "rejected", like the executor's
                // unsupported-schema refusal — and, like it, still thrown rather than acknowledged.
                // The allowlist is per-deployment configuration another replica (or the next
                // deploy) may accept, and an acknowledged job has no other copy; the transport's
                // redelivery/dead-letter policy decides.
                AsyncResponseDiagnostics.RecordWorkerOutcome("rejected");
                throw;
            }

            // The job crossed a serialization boundary (broker → ingress): restore any ambient
            // context its propagators captured before executing it.
            using (_propagation.RestoreFor(job))
                await _workerJobExecutor.ExecuteAsync(job).ConfigureAwait(false);
        }
        catch (DurableFlowInterruptedException)
        {
            // A host-stop hand-back, not a failure: the executor records it as neither failed nor
            // an error span, and the transport leaves the delivery unsettled for redelivery. Logged
            // at Error here, it would raise an alert on every rolling deploy.
            throw;
        }
        catch (DurableFlowLeaseContendedException ex) when (ex.IsHeldByOwnJob)
        {
            // Not a failure either: the flow that this job wakes up is still running on it. For a flow that waits long
            // that is every few minutes, and the transport and the engine say so as well.
            SafeLog.Try((Logger: _logger, ex.FlowId), static state => state.Logger.LogDebug(
                "The flow {FlowId} that a worker job wakes up is still running on this very job. The transport keeps the job.",
                state.FlowId));
            throw;
        }
        catch (Exception ex)
        {
            // Guarded so the job's own exception is what propagates: transports classify it (a
            // lease hand-back, an oversized re-publish), and a provider that throws would replace
            // it.
            SafeLog.Try((Logger: _logger, Error: ex), static state => state.Logger.LogError(state.Error, "Ingress worker job execution failed."));
            AsyncResponseDiagnostics.SetError(activity, ex);

            // Propagate: the transport dispatcher owns the retry/dead-letter decision for worker
            // jobs (per its AckMode and MaxDeliveryAttempts). Swallowed here, a failed job would be
            // acknowledged as a success: nothing would redeliver it, and the waiter would burn its
            // full timeout.
            throw;
        }
    }

    /// <summary>
    /// The schema version of a worker envelope that did not parse as this build's, when it names
    /// one this build does not support. <c>null</c> for everything no build can read: text that is
    /// not a JSON object, no version, or a supported version with a broken body.
    /// </summary>
    private static int? UnsupportedSchemaVersion(string messageJson)
    {
        try
        {
            using var document = System.Text.Json.JsonDocument.Parse(messageJson);
            if (document.RootElement.ValueKind != System.Text.Json.JsonValueKind.Object)
                return null;

            int? version = null;
            foreach (var property in document.RootElement.EnumerateObject())
            {
                // Any casing, and the last one wins, as when the envelope itself is read.
                if (string.Equals(property.Name, nameof(WorkerJobEnvelope.SchemaVersion), StringComparison.OrdinalIgnoreCase)
                    && property.Value.ValueKind == System.Text.Json.JsonValueKind.Number
                    && property.Value.TryGetInt32(out var value))
                {
                    version = value;
                }
            }

            return version is { } found && !WorkerJobEnvelopeSchema.IsReadable(found) ? found : null;
        }
        catch (Exception ex) when (ex is System.Text.Json.JsonException or ArgumentException or InvalidOperationException)
        {
            // Not JSON, or no valid Unicode: half a surrogate pair in the text as it is, or written as an
            // escape in a property's name.
            return null;
        }
    }
}
