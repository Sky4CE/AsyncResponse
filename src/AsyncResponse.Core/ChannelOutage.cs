using Microsoft.Extensions.Logging;
using System.Runtime.CompilerServices;

namespace AsyncResponse;

/// <summary>
/// Tells the ingress that a publish failed because the response channel itself could not be reached:
/// a lost connection, a client timeout, a store that is failing over.
/// <para>
/// The ingress retries a failed publish for a few seconds and then fails the waiter with the error
/// (<see cref="AsyncResponseIngress"/>). For such an error that is the wrong ending: the worker's
/// response is intact, and the failure goes through the same channel — sent just as the channel comes
/// back, it is delivered, and a successful response ends as a connection error. A marked error goes to
/// the transport instead, which delivers the response again.
/// </para>
/// <para>
/// A mark beside the exception, not a type of its own: whoever publishes directly keeps catching what the
/// client library throws. And set where the channel does its I/O, not judged by type in the ingress:
/// a resume callback that runs inside the publish may fail with the same type for reasons of its own.
/// </para>
/// <para>
/// Beside it and not in its <see cref="Exception.Data"/>: a client library may hand the same instance to several
/// callers, and SqlClient copies the data of the one it keeps for its login pause at the same moment.
/// </para>
/// </summary>
internal static class ChannelOutage
{
    private static readonly ConditionalWeakTable<Exception, object> _marked = new();
    private static readonly object _mark = new();

    /// <summary>
    /// Marks <paramref name="exception"/> and returns <c>false</c>, so it can end an exception filter
    /// that marks what passes by and catches nothing:
    /// <c>catch (Exception ex) when (IsConnectionFault(ex) &amp;&amp; ChannelOutage.Mark(ex)) { throw; }</c>.
    /// </summary>
    public static bool Mark(Exception exception)
    {
        _marked.AddOrUpdate(exception, _mark);
        return false;
    }

    /// <summary>Whether <paramref name="exception"/> carries the mark.</summary>
    public static bool IsMarked(Exception exception) => _marked.TryGetValue(exception, out _);

    /// <summary>
    /// The level of the line which says that a wait could not begin: an error, but an outage only as often as
    /// <paramref name="reports"/> lets it pass. While its channel is out of reach, a durable flow tries again every few
    /// seconds, and hundreds of them may wait.
    /// </summary>
    public static LogLevel LevelOfFailedWait(Exception exception, Throttle reports)
        => IsMarked(exception) && !reports.TryPass() ? LogLevel.Debug : LogLevel.Error;
}
