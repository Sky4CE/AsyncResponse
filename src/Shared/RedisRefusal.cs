namespace AsyncResponse.Internal;

/// <summary>
/// Remembers that Redis has refused a command, so that it is not sent, and refused, every time. Only for a
/// few minutes: an ACL is changed in steps, and what sounds like a refusal may have been a server in trouble.
/// Source-linked into the Redis channel and transport packages, like <see cref="RedisReplies"/>.
/// </summary>
internal sealed class RedisRefusal(TimeProvider _timeProvider)
{
    /// <summary>How long a refusal is remembered before the command is tried again.</summary>
    internal static readonly TimeSpan AskAgainAfter = TimeSpan.FromMinutes(5);

    // A boxed timestamp, to be read and replaced in one piece.
    private object? _refusedAt;

    /// <summary>Whether the command was refused less than <see cref="AskAgainAfter"/> ago.</summary>
    public bool Holds => Volatile.Read(ref _refusedAt) is long refusedAt && _timeProvider.GetElapsedTime(refusedAt) < AskAgainAfter;

    /// <summary>Notes a refusal, and returns whether it is the first one.</summary>
    public bool Note() => Interlocked.Exchange(ref _refusedAt, _timeProvider.GetTimestamp()) is null;
}
