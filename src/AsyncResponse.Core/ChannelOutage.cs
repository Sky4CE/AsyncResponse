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
/// A mark on the exception, not a type of its own: whoever publishes directly keeps catching what the
/// client library throws. And set where the channel does its I/O, not judged by type in the ingress:
/// a resume callback that runs inside the publish may fail with the same type for reasons of its own.
/// </para>
/// </summary>
internal static class ChannelOutage
{
    private const string Marker = "asyncresponse.channel_outage";

    /// <summary>
    /// Marks <paramref name="exception"/> and returns <c>false</c>, so it can end an exception filter
    /// that marks what passes by and catches nothing:
    /// <c>catch (Exception ex) when (IsConnectionFault(ex) &amp;&amp; ChannelOutage.Mark(ex)) { throw; }</c>.
    /// </summary>
    public static bool Mark(Exception exception)
    {
        try
        {
            exception.Data[Marker] = true;
        }
        catch
        {
            // An exception type that refuses the mark (Data overridden, or read-only) is treated as an
            // unmarked one.
        }

        return false;
    }

    /// <summary>Whether <paramref name="exception"/> carries the mark.</summary>
    public static bool IsMarked(Exception exception)
    {
        try
        {
            return exception.Data.Contains(Marker);
        }
        catch
        {
            return false;
        }
    }
}
