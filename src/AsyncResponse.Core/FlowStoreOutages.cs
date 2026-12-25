using System.Data.Common;
using System.Net.Sockets;

namespace AsyncResponse;

/// <summary>A flow state store that can tell more from its own failures than their .NET types say.</summary>
internal interface IFlowStoreFaults
{
    /// <summary>
    /// Whether <paramref name="error"/>, one of the exceptions that a call of the store has ended with, says that the backend is
    /// away or cannot take the call now, so that the same call may succeed later.
    /// </summary>
    bool IsOutage(Exception error);

    /// <summary>
    /// Whether <paramref name="error"/> is a write that a server has refused because it takes none: the former primary, mostly,
    /// after a failover. Only for a store that empties its connection pool then.
    /// </summary>
    bool IsRefusedAsReadOnly(Exception error) => false;
}

/// <summary>
/// Tells an outage of the flow store from every other failure of a call. While the store is away nobody else can take a run
/// over either, as a rule, so an execution keeps what it holds and repeats the call. Not for ever: it may be this process
/// alone that cannot reach the store. Any other failure would only come again.
/// </summary>
internal static class FlowStoreOutages
{
    /// <summary>
    /// The first and the longest pause between two tries, wherever a call of the engine is repeated for a store that is away.
    /// After a former primary has refused one it is longer (<see cref="PauseAfter"/>).
    /// </summary>
    internal static readonly TimeSpan BaseDelay = TimeSpan.FromMilliseconds(250), MaxDelay = TimeSpan.FromSeconds(10);

    /// <summary>
    /// The shortest pause after a server has said that it takes no writes. The stores empty their connection pool then, but
    /// only every ten seconds: until the address leads to the new primary, a new connection is one to the former primary too.
    /// A call that is repeated sooner puts such a connection back into the pool, where the next call finds it.
    /// </summary>
    internal static readonly TimeSpan FormerPrimaryPause = TimeSpan.FromSeconds(10);

    /// <summary>
    /// Whether <paramref name="error"/>, thrown by a call of <paramref name="store"/>, is an outage. Not to be asked about a
    /// call that its caller has cancelled, which some drivers report as a time-out.
    /// </summary>
    public static bool IsOutage(IFlowStateStore store, Exception error)
        // These are about the ledger, the arguments or this process, whatever has led to them.
        => error is not (FlowStateUnreadableException or FlowStateTooLargeException or ArgumentException or ObjectDisposedException)
            && HasCause(error, cause => LooksLikeOne(cause) || (store is IFlowStoreFaults faults && faults.IsOutage(cause)));

    /// <summary>
    /// The pause before a call of <paramref name="store"/> is repeated that <paramref name="error"/> has ended:
    /// <paramref name="pause"/>, or <see cref="FormerPrimaryPause"/> and a little more where that is longer. The little more
    /// differs, so that not every run of every replica comes back in the same moment.
    /// </summary>
    public static TimeSpan PauseAfter(IFlowStateStore store, Exception error, TimeSpan pause)
    {
        if (!HasCause(error, cause => cause is ReadOnlyServerException || (store is IFlowStoreFaults faults && faults.IsRefusedAsReadOnly(cause))))
            return pause;

        var shortest = FormerPrimaryPause + AsyncResponseRetry.Backoff(1, TimeSpan.FromSeconds(2), TimeSpan.FromSeconds(2));
        return pause > shortest ? pause : shortest;
    }

    /// <summary>
    /// The end of every such pause: a moment of real time, whatever the engine's clock says. A clock that jumps, or that a test
    /// moves far ahead, ends many pauses at once, and the repetition would be a loop that only takes a processor.
    /// </summary>
    public static Task PauseForRealAsync() => Task.Delay(1);

    /// <summary>
    /// Whether <paramref name="failures"/> tries are more than fit into <paramref name="limit"/>. The pauses do not take the
    /// time they should then, so the limit would not be reached by time either. (From the seventh on, each is at least half of
    /// <see cref="MaxDelay"/>.)
    /// </summary>
    public static bool IsTooOften(int failures, TimeSpan limit) => failures > 10 + limit / (MaxDelay / 2);

    private static bool HasCause(Exception error, Func<Exception, bool> isMeant)
    {
        try
        {
            for (var cause = error; cause is not null; cause = cause.InnerException)
            {
                if (isMeant(cause))
                    return true;
            }
        }
        catch
        {
            // The properties of a driver's exception may throw. It says nothing then.
        }

        return false;
    }

    /// <summary>What the .NET types say, for any store: an application's own, or one behind a decorator.</summary>
    private static bool LooksLikeOne(Exception cause) => cause switch
    {
        TimeoutException or SocketException or ReadOnlyServerException or DbException { IsTransient: true } => true,
        FileNotFoundException or FileLoadException or DirectoryNotFoundException => false, // about a file of this process
        _ => cause is IOException
    };
}
