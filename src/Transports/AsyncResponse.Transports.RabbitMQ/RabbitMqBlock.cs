using System.Diagnostics;

namespace AsyncResponse.Transports.RabbitMQ;

/// <summary>
/// Whether the broker blocks a connection. During a memory or disk alarm RabbitMQ stops reading from every
/// connection that publishes, from its first publish on. That one and whatever is written after it are neither
/// refused nor lost: the broker takes all of it when the alarm ends, however much later that is, and whether or
/// not anybody still waits for it.
/// </summary>
internal sealed class RabbitMqBlock
{
    /// <summary>Of a connection that is never blocked.</summary>
    public static readonly RabbitMqBlock Never = new();

    private readonly object _gate = new();
    private TaskCompletionSource _began = NewSource();
    private TaskCompletionSource? _ended;

    /// <summary>Completes when the broker blocks the connection; completed for as long as it does.</summary>
    public Task Began => Volatile.Read(ref _began).Task;

    /// <summary>
    /// Completes when the broker takes publishes again. Also when the connection goes down, because the next one
    /// starts unblocked. <c>null</c> while the connection is not blocked.
    /// </summary>
    public Task? Ended => Volatile.Read(ref _ended)?.Task;

    public void Begin()
    {
        lock (_gate)
        {
            if (_ended is not null)
                return;

            Volatile.Write(ref _ended, NewSource());
            _began.TrySetResult();
        }
    }

    public void End()
    {
        lock (_gate)
        {
            if (_ended is not { } ended)
                return;

            Volatile.Write(ref _began, NewSource());
            Volatile.Write(ref _ended, null);
            ended.TrySetResult();
        }
    }

    /// <summary>Its continuations never run under the lock, nor on the client's reading loop.</summary>
    private static TaskCompletionSource NewSource() => new(TaskCreationOptions.RunContinuationsAsynchronously);
}

/// <summary>
/// A publish that did not get through, or may not have, because the broker blocks the connection. Nothing is wrong
/// with what was published: the same publish works once the alarm is over.
/// </summary>
internal sealed class RabbitMqBlockedException(string message, Task ended, Task? sent = null, Exception? innerException = null)
    : TimeoutException(message, innerException)
{
    /// <summary>When it is worth another try (<see cref="RabbitMqBlock.Ended"/>).</summary>
    public Task Ended { get; } = ended;

    /// <summary>
    /// The publish itself, if it went out and still counts: it ends with the broker's confirm when the alarm does, or
    /// fails with the connection.
    /// </summary>
    public Task? Sent { get; } = sent;

    private readonly long _createdAt = Stopwatch.GetTimestamp();

    /// <summary>
    /// The one behind <paramref name="failure"/>, which a job may have wrapped in exceptions of its own, if it is no
    /// older than the run that began at <paramref name="runStartedAt"/> (a <see cref="Stopwatch"/> timestamp). An older
    /// one excuses nothing: a job that keeps throwing it (a memoized task) would otherwise run for ever, uncounted.
    /// </summary>
    public static RabbitMqBlockedException? Behind(Exception? failure, long runStartedAt)
    {
        for (var depth = 0; failure is not null && depth < 32; failure = failure.InnerException, depth++)
        {
            if (failure is RabbitMqBlockedException blocked)
                return blocked._createdAt >= runStartedAt ? blocked : null;
        }

        return null;
    }
}
