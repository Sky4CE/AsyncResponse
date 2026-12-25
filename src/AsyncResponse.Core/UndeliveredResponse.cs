using System.Diagnostics;
using System.Runtime.ExceptionServices;

namespace AsyncResponse;

/// <summary>
/// Keeps a job that has succeeded from being reported as failed. Many jobs answer every exception with
/// <see cref="IAsyncResponsePublisher.SetException"/>, that of their own <c>SetResponse</c> included. When it says that the
/// channel was out of reach, that nobody could tell who waits, or that a recovery callback failed over it, the response is
/// intact and has gone nowhere. A failure in
/// its place would be delivered as soon as the channel is back: the waiter would get it, or the failure callback would run,
/// for work that is done. So it is not published but thrown again, and the job is repeated.
/// </summary>
internal static class UndeliveredResponse
{
    /// <summary>
    /// Throws <paramref name="exception"/> again when it is, or has inside it, one that says that the response for
    /// <paramref name="correlationId"/> could not be delivered. For every channel's <c>SetException</c>, before it publishes.
    /// </summary>
    public static void ThrowIfReported(Exception exception, string correlationId, Activity? activity)
    {
        if (!IsReportedBy(exception, correlationId))
            return;

        AsyncResponseDiagnostics.SetError(activity, exception);
        ExceptionDispatchInfo.Throw(exception);
    }

    private static bool IsReportedBy(Exception exception, string correlationId) => exception switch
    {
        // About another response, it is what the job has failed with.
        RecoveryStateUnconfirmedException unconfirmed => string.Equals(unconfirmed.CorrelationId, correlationId, StringComparison.Ordinal),
        RecoveryStateUnreadableException unreadable => string.Equals(unreadable.CorrelationId, correlationId, StringComparison.Ordinal),
        // Its callback has failed, and not the work it was called for.
        RecoveryCallbackFailedException failed => string.Equals(failed.CorrelationId, correlationId, StringComparison.Ordinal),
        _ when ChannelOutage.IsMarked(exception) => true,
        AggregateException several => several.InnerExceptions.Any(inner => IsReportedBy(inner, correlationId)),
        { InnerException: { } inner } => IsReportedBy(inner, correlationId),
        _ => false
    };
}
