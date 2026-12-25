namespace AsyncResponse;

/// <summary>
/// A response that nobody waits for in any process and that this one cannot read, although nothing need be wrong with it: its
/// payload type is not in this build, or the process lacks an assembly, or memory. Another replica may read it, or the next
/// build, so it goes back to the transport for as long as somebody may want it.
/// <para>
/// The resume callback of the flow engine gets this in place of the payload. Only the ledger tells whether the run still
/// waits for the response, and that can be asked without reading it.
/// </para>
/// </summary>
/// <param name="Refusal">What the publish fails with while somebody still waits.</param>
internal sealed record UnreadableResponse(RecoveryStateUnreadableException Refusal)
{
    /// <summary>
    /// Whether a publish has failed over such a response. It is of no use to try that again at once, and the responses behind it
    /// can be read. So a transport that keeps to the order of its queue puts it behind them, and gives it up after a while.
    /// </summary>
    public static bool HasStopped(Exception publish) => publish is RecoveryStateUnreadableException { ConcernsResponse: true };

    /// <summary>The same for want of the payload type alone, which this process does not get within a few seconds.</summary>
    public static bool LacksItsType(Exception publish) => HasStopped(publish) && publish.InnerException is null;
}
