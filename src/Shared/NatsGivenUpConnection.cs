using Microsoft.Extensions.Logging;
using NATS.Client.Core;

// Linked into the NATS channel and the NATS transport, see NatsPublishPermissions.cs.
#if NATS_CHANNEL
namespace AsyncResponse.Channels.NATS;
#else
namespace AsyncResponse.Transports.NATS;
#endif

/// <summary>
/// Says once that NATS.Net has given the application's connection up. It does so for good, and every call on
/// the connection fails from then on: the server refused the same login twice in a row (its authentication came
/// back later than the server itself, say), or <c>NatsOpts.MaxReconnectRetry</c> was reached.
/// </summary>
internal sealed class NatsGivenUpConnection(INatsConnection connection, ILogger? logger)
{
    private int _said;

    /// <summary>
    /// Looks at the connection after a call on it has failed. Always <c>false</c>, so that it can be an
    /// exception filter that catches nothing.
    /// </summary>
    public bool ReportAndPass()
    {
        if (connection.ConnectionState != NatsConnectionState.Failed || Interlocked.Exchange(ref _said, 1) != 0)
            return false;

        SafeLog.Try(logger, static log => log?.LogError(
            "NATS.Net has given up this process's NATS connection for good, after the server refused the same login twice or NatsOpts.MaxReconnectRetry was reached. " +
            "Until the process is restarted it takes no jobs and no responses over NATS, its waits hear nothing until they time out, and new ones fail. Restart it, and set NatsOpts.IgnoreAuthErrorAbort = true so that a login refused for a while ends no connection."));
        return false;
    }
}
