namespace AsyncResponse;

/// <summary>
/// Thrown when it cannot be confirmed whether a response still has a live waiter or a recovery
/// registration to go to — so it must not be settled on the answer at hand. The inner exception
/// says what failed:
/// <list type="bullet">
/// <item><description>
/// The registrations. <see cref="IRecoveryStateStore.GetAllAsync"/> throws it when the store cannot
/// confirm that its answer includes every registration saved before the lookup. The MongoDB
/// channel's lookup, for one, first gets a majority-acknowledged write through and only then reads
/// the registrations: a primary that a partition has deposed keeps serving reads until it notices,
/// and its answer can miss registrations the new primary took. While no majority acknowledges that
/// write (such a deposed primary, or a primary-secondary-arbiter set with its secondary down) the
/// lookup is refused with this exception, the store's own error inside.
/// </description></item>
/// <item><description>
/// The waiter. A channel throws it from <c>SetResponse</c>/<c>SetException</c> when it cannot tell
/// whether a waiter is live: its liveness probe got no usable answer or one that contradicts the
/// delivery, or its own connection dropped or stopped answering while the publish waited to be
/// acknowledged.
/// </description></item>
/// </list>
/// <para>
/// No registration was dispatched or consumed. Like
/// <see cref="RecoveryStateUnreadableException"/>, the response must not be acknowledged as handled:
/// the broker ingress retries it on its ladder and then propagates it without escalating through
/// <c>SetException</c> — that escalation asks the same question again, and once it is answered it
/// would tell the waiter, or run the FAILURE callback, that a response the worker produced
/// successfully had failed — so the transport redelivers the original response, which settles once
/// the answer can be confirmed. A direct caller of <c>SetResponse</c>/<c>SetException</c> should
/// retry the same way. <c>SetException</c> does not publish this exception for the same correlation id,
/// also not inside another one: it throws it again.
/// </para>
/// </summary>
public sealed class RecoveryStateUnconfirmedException : InvalidOperationException
{
    /// <summary>
    /// Creates the exception for <paramref name="correlationId"/>, wrapping what failed: the store's
    /// own error, or the channel's account of what it could not confirm.
    /// </summary>
    public RecoveryStateUnconfirmedException(string? correlationId, Exception innerException)
        : base(
            $"It could not be confirmed whether the response for correlation id '{correlationId}' still has a live waiter or a " +
            "recovery registration to go to (the inner exception says what failed). No registration was dispatched and the " +
            "response must not be acknowledged as handled; retry the delivery.",
            innerException)
    {
        CorrelationId = correlationId;
    }

    /// <summary>The correlation id of the response that could not be settled.</summary>
    public string? CorrelationId { get; }
}
