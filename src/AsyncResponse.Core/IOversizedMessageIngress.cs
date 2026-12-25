namespace AsyncResponse;

/// <summary>
/// The ingress for a transport that looks at the size of a message before it fetches the body, and leaves a body over
/// <see cref="AsyncResponseOptions.MaxInboundMessageChars"/> where it is. What becomes of such a message, its log line and its
/// metric are the same as for one that was handed over whole.
/// </summary>
internal interface IOversizedMessageIngress
{
    /// <summary>
    /// Refuses a response and tells its waiter. Like <see cref="IAsyncResponseIngress.HandleResponseMessageAsync"/> it throws when the
    /// waiter could not be told, and then the message must not be acknowledged.
    /// </summary>
    /// <param name="size">The size of the body, in <paramref name="unit"/>.</param>
    /// <param name="unit">What it is counted in, as a plural: "bytes".</param>
    /// <param name="correlationId">The id from the message's header or columns; <c>null</c> when only the body has one.</param>
    Task RefuseResponseAsync(long size, string unit, string? correlationId);

    /// <summary>Refuses a worker job. Nobody waits for that: whoever enqueued it was told by <see cref="WorkerJobTooLargeException"/>.</summary>
    void RefuseWorkerJob(long size, string unit);
}
