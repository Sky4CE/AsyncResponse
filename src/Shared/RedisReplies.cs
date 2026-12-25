using StackExchange.Redis;

namespace AsyncResponse.Internal;

/// <summary>
/// Reads the refusals of a Redis server: which of them will pass, and which are meant for the command itself.
/// Source-linked into the Redis channel and transport packages (separate packages cannot share compiled
/// code), so that both read them the same way.
/// </summary>
internal static class RedisReplies
{
    /// <summary>
    /// Whether the server says that it cannot serve the command for the moment: it is failing over, loading
    /// its data, moving the slot, busy with somebody's script, or takes no writes because it has too few
    /// replicas or could not write its snapshot. It answers so instead of running the command, which can
    /// therefore be sent again. So can one that a cluster has redirected and the client could not follow: the
    /// node it asked has not run it either. Lost connections and timeouts are the caller's to add.
    /// </summary>
    public static bool IsTransient(Exception exception)
        => exception is RedisServerException reply
           && (reply.Kind is RedisErrorKind.Loading
                   or RedisErrorKind.ClusterDown
                   or RedisErrorKind.MasterDown
                   or RedisErrorKind.TryAgain
                   or RedisErrorKind.ReadOnly
                   or RedisErrorKind.NoReplicas
                   or RedisErrorKind.Misconfigured
                   or RedisErrorKind.Busy
                   or RedisErrorKind.Moved
                   or RedisErrorKind.Ask
                   or RedisErrorKind.UnknownRedirectTarget
               || RefusedTheWriteOfAScript(reply.Message));

    /// <summary>
    /// Whether the client (its command map) or the server refuses the command itself, and will again: the
    /// server does not have it (scripts on Garnet, unless it is told otherwise), or an ACL forbids it or the
    /// keys it names. NOSCRIPT is one of them: the client loads the script and tries twice, so it may not load
    /// any. A reply of an unknown kind counts as well: every caller has another way, which meets the same
    /// trouble and reports it.
    /// </summary>
    public static bool IsRefusal(Exception exception)
        => exception is RedisCommandException
           || (exception is RedisServerException
               {
                   Kind: RedisErrorKind.NoPermission
                       or RedisErrorKind.NotPermitted
                       or RedisErrorKind.NoScript
                       or RedisErrorKind.UnknownCommand
                       or RedisErrorKind.UnknownError
                       or RedisErrorKind.Unknown
               }
               && !IsTransient(exception));

    /// <summary>
    /// Redis 6.2 words a refused write that a script runs into as
    /// <c>ERR Error running script (call to f_…): @user_script:41: @user_script: 41: -READONLY You can't write …</c>,
    /// and StackExchange.Redis goes by the first word. Later versions begin with <c>READONLY</c> here too. The first
    /// write of a script is the one that is refused, so the script has changed nothing.
    /// </summary>
    private static bool RefusedTheWriteOfAScript(string reply)
        => reply.Contains(": -READONLY ", StringComparison.Ordinal)
           || reply.Contains(": -MISCONF ", StringComparison.Ordinal)
           || reply.Contains(": -NOREPLICAS ", StringComparison.Ordinal);
}
