namespace AsyncResponse;

/// <summary>
/// Tells the wake-ups of a run that wait in this process for its lease when an execution in this process has given that
/// lease back. A run that hands itself over publishes its next wake-up first and gives its lease back afterwards, so the
/// wake-up can be here before the lease is free. Without the signal it would sleep for a whole poll, and for ever on a
/// virtual clock that nobody moves.
/// </summary>
internal sealed class FlowLeaseReleases : FlowSignals;
