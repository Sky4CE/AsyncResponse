namespace AsyncResponse;

/// <summary>
/// Raised by the lost-subscriber fallback when a response payload published through
/// <see cref="IAsyncResponsePublisher.SetResponse{T}"/> reports — via
/// <see cref="IAsyncResponsePayload.OnRecovery"/> returning <see cref="RecoveryAction.Fail"/> —
/// that it should <em>not</em> resume the flow, and no subscriber was listening on the correlation channel
/// (typically after a redeploy/restart). Also raised for a response that could not be resumed
/// although it did not decline: its payload could not be classified (the payload type no longer
/// resolves, or the payload cannot be read as that type), or no resume callback is registered. The
/// message says which, and <see cref="Exception.InnerException"/> is what reading the payload threw.
/// <para>
    /// Instances of this exception are passed to the failure callback registered through
    /// <see cref="IRecoverableAsyncResponseBuilder"/>, so a failed domain response takes the same
    /// failure path as a technical <c>SetException</c>. Handlers can pattern-match on this type to
    /// distinguish a domain failure (with its payload) from a technical error.
/// </para>
/// </summary>
public sealed class AsyncResponseDomainFailureException : Exception
{
    /// <summary>Creates the exception for a payload that declined to resume the flow.</summary>
    public AsyncResponseDomainFailureException(
        string? correlationId,
        string? payloadTypeFullName,
        string? payloadJson)
        : base(BuildMessage(correlationId, payloadTypeFullName))
    {
        CorrelationId = correlationId;
        PayloadTypeFullName = payloadTypeFullName;
        PayloadJson = payloadJson;
    }

    /// <summary>
    /// For a response that did not decline to resume and still cannot be resumed.
    /// <paramref name="reason"/> completes "arrived while no subscriber was listening and …";
    /// <paramref name="fault"/> is what reading the payload threw, if that is the reason.
    /// </summary>
    internal AsyncResponseDomainFailureException(
        string? correlationId,
        string? payloadTypeFullName,
        string? payloadJson,
        string reason,
        Exception? fault = null)
        : base($"Async response for correlationId '{correlationId}' (payload type '{payloadTypeFullName}') " +
               $"arrived while no subscriber was listening and {reason}. " +
               "See the PayloadJson property for the response payload.",
               fault)
    {
        CorrelationId = correlationId;
        PayloadTypeFullName = payloadTypeFullName;
        PayloadJson = payloadJson;
    }

    /// <summary>The correlation id of the channel the response was published on.</summary>
    public string? CorrelationId { get; }

    /// <summary>Full name of the payload type the original waiter was registered for.</summary>
    public string? PayloadTypeFullName { get; }

    /// <summary>
    /// JSON snapshot of the payload that did not resume the flow. This is business data and may
    /// carry PII — it lives on the property (opt-in to read) and is deliberately <em>not</em>
    /// embedded in <see cref="Exception.Message"/>, so it is not swept into generic exception
    /// logging by default.
    /// </summary>
    public string? PayloadJson { get; }

    private static string BuildMessage(string? correlationId, string? payloadTypeFullName)
        => $"Async response for correlationId '{correlationId}' (payload type '{payloadTypeFullName}') " +
           "declined to resume the flow while no subscriber was listening. " +
           "See the PayloadJson property for the response payload.";
}
