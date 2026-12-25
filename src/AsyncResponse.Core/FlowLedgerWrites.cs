namespace AsyncResponse;

/// <summary>
/// Tells an execution that waits in this process for an answer when somebody else in this process has written the ledger of its
/// run: a recovered answer, a reported failure, what an operator has done to the run. It looks at the ledger at once then.
/// Without the signal that would take a minute at the least (<see cref="DurableFlowContext.FirstLedgerLook"/>), and for ever on a
/// virtual clock that nobody moves.
/// <para>
/// To be announced once the write has landed. Nothing else depends on it: the ledger is what counts.
/// </para>
/// </summary>
internal sealed class FlowLedgerWrites : FlowSignals;
