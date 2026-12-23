using MongoDB.Driver;

namespace AsyncResponse.Internal;

/// <summary>
/// Classifies MongoDB driver exceptions as transient (worth an in-process retry) versus
/// permanent. Shared by every MongoDB retry loop so the classification cannot drift between the
/// channel's publish retry and the transport's publish retry.
/// </summary>
/// <remarks>
/// <see cref="MongoConnectionPoolPausedException"/> is listed on its own because it derives from
/// <see cref="MongoClientException"/>, not from <see cref="MongoConnectionException"/>, and carries
/// no <c>RetryableWriteError</c> label: the driver raises it for an operation that was waiting for a
/// connection when a primary change cleared the pool, so nothing was sent, and the next attempt
/// finds the new primary. <see cref="MongoWaitQueueFullException"/> has the same base and is thrown
/// before anything is sent as well: five hundred operations already wait for a server or a
/// connection, which is what an outage does to a client the application shares.
/// <para>
/// The error codes are those the driver retries a READ on, once, and those with which a mongos
/// reports a shard it cannot reach. The server labels only writes <c>RetryableWriteError</c>, and the
/// subscriber count, the first step of every publish, is a read.
/// </para>
/// <para>
/// A lapsed majority <c>wtimeout</c> (<see cref="MongoWriteConcerns.IsReplicationTimeout"/>) is
/// deliberately NOT transient: the write already applied on the primary, and a retry re-waits on
/// the same replication — lapsing again for as long as the set stays degraded — or, for a
/// consumable transport document, re-creates a job a subscriber already ran and deleted. The
/// stores settle it where they write instead (see <see cref="MongoWriteConcerns.BoundedMajority(MongoDB.Driver.WriteConcern?, TimeSpan)"/>).
/// </para>
/// </remarks>
internal static class MongoTransientFaults
{
    public static bool IsTransient(Exception exception)
        => exception is not OperationCanceledException
           && (exception is MongoConnectionException
               or MongoConnectionPoolPausedException
               or MongoWaitQueueFullException
               or MongoNotPrimaryException
               or MongoNodeIsRecoveringException
               or MongoExecutionTimeoutException
               or TimeoutException
               || ServerIsUnreachable(ErrorCode(exception))
               || (exception is MongoException mongoException
                   && (mongoException.HasErrorLabel("RetryableWriteError")
                       || mongoException.HasErrorLabel("RetryableError")))); // refused under overload, before it ran

    private static bool ServerIsUnreachable(int? code) => code is
        6 or 7         // HostUnreachable, HostNotFound
        or 89 or 9001  // NetworkTimeout, SocketException
        or 133         // FailedToSatisfyReadPreference: the shard has no primary
        or 134         // ReadConcernMajorityNotAvailableYet
        or 262;        // ExceededTimeLimit

    // A command exception the driver built without a server reply has no result to read a code from.
    private static int? ErrorCode(Exception exception) => exception switch
    {
        MongoCommandException { Result: not null } command => command.Code,
        MongoWriteException { WriteError: { } error } => error.Code,
        _ => null
    };
}
