namespace AsyncResponse;

/// <summary>
/// Thrown out of an <see cref="IDurableFlowContext"/> call when <em>this execution attempt</em> of
/// a flow was interrupted — not when the step, or the run, failed:
/// <list type="bullet">
/// <item>the run parked (a durable timer or a child flow suspended it, or the host stopped while a
/// timer or an awaited step waited in process and the wait was handed over to a fresh delivery; its
/// wake-up is already published and the next delivery replays from the checkpoints);</item>
/// <item>the host is stopping and the delivery is handed back to the worker transport, to be
/// redelivered after the restart: a wait whose hand-over cannot be published, a timer reached or a
/// wait taken up again on a host that was stopping already, a call given a token that the stop has
/// cancelled with it (<c>ApplicationStopping</c> passed along), or a wake-up still waiting for another
/// worker's execution lease. The step's checkpoint is left untouched, so the replay waits out the
/// remainder; an awaited step also keeps its lost-subscriber recovery registration, which catches a
/// response that lands meanwhile. Flow code that swallows the exception gets it again from every
/// later context call.</item>
/// </list>
/// <para>
/// Nothing went wrong with the work, so flow code must let it propagate: a catch-all that treats
/// it as a step failure runs compensation — or throws <see cref="DurableFlowFailedException"/> and
/// terminally fails the run — because of a deploy. The filter for a failed step names this type and
/// <see cref="DurableFlowLeaseLostException"/>, and asks the token that flow code passes along, if it does:
/// <c>catch (Exception ex) when (ex is not (DurableFlowInterruptedException or DurableFlowLeaseLostException)
/// &amp;&amp; !token.IsCancellationRequested)</c>.
/// </para>
/// <para>
/// It derives from <see cref="OperationCanceledException"/>. Do not exclude that type as a whole: an
/// <c>HttpClient</c> whose <c>Timeout</c> has run out throws one too (<c>TaskCanceledException</c>), and that
/// is a failure of the step like any other.
/// </para>
/// </summary>
public class DurableFlowInterruptedException : OperationCanceledException
{
    /// <summary>Creates the exception with an operator-facing message.</summary>
    public DurableFlowInterruptedException(string message) : base(message)
    {
    }

    /// <summary>Creates the exception wrapping the cancellation (or other signal) that interrupted the attempt.</summary>
    public DurableFlowInterruptedException(string message, Exception? innerException) : base(message, innerException)
    {
    }
}
