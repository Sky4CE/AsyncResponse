namespace AsyncResponse;

/// <summary>
/// A server that takes no writes was asked something that only the primary can answer with "no": whether a run
/// exists, whether anybody waits. A standby may simply not have the row yet, and an answer of "no" would get a
/// wake-up or a response acknowledged. So the question fails instead, and whoever asked tries again.
/// </summary>
internal sealed class ReadOnlyServerException(string question, string server) : InvalidOperationException(
    $"{question} was asked of a {server} server that takes no writes: a standby, or a former primary that pooled connections " +
    "still lead to after a failover. It may not have the newest rows, so its answer proves nothing. The pooled connections " +
    "are being replaced. If this goes on, the connection string leads to a read-only server.");
