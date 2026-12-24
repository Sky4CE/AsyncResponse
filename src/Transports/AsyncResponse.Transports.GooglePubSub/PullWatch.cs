using Microsoft.Extensions.Logging;

namespace AsyncResponse.Transports.GooglePubSub;

/// <summary>
/// Notices when none of a subscription's streaming pulls works. The client library opens a pull that has
/// failed again by itself, for about 47 minutes before it gives up, or without an end where every attempt
/// takes long, and tells nobody: the subscriber looks healthy and receives nothing.
/// <para>
/// One per subscriber service, for all its connections and across the clients it builds. It has no timer of
/// its own: it looks whenever a pull ends, is answered or is kept alive.
/// </para>
/// </summary>
internal sealed class PullWatch(ILogger logger, string subscription, string role, TimeProvider clock)
{
    /// <summary>How long no pull has worked before that is worth a warning. Shorter interruptions are routine.</summary>
    private static readonly TimeSpan WorthAWarning = TimeSpan.FromMinutes(1);

    /// <summary>A pull still open after this long has been accepted: a refusal comes with the first answer.</summary>
    private static readonly TimeSpan LongEnough = TimeSpan.FromSeconds(10);

    private readonly object _gate = new();
    private long? _workedAt; // until a pull has worked: when the first one was opened
    private bool _reported;

    /// <summary>
    /// The service answers the client's keep-alives, as Pub/Sub does and the emulator need not. A pull that
    /// gets no answer is no proof of a connection then, however long it stays open.
    /// </summary>
    private volatile bool _answersKeepAlives;

    /// <summary>The client library opens a pull.</summary>
    public Pull Open()
    {
        var now = clock.GetTimestamp();
        lock (_gate)
            _workedAt ??= now;

        return new Pull(this);
    }

    private long Now() => clock.GetTimestamp();

    private TimeSpan Since(long timestamp) => clock.GetElapsedTime(timestamp);

    private void Works()
    {
        var now = Now();
        TimeSpan silence;
        lock (_gate)
        {
            silence = clock.GetElapsedTime(_workedAt ?? now, now);
            _workedAt = now;
            if (!_reported)
                return;

            _reported = false;
        }

        SafeLog.Try(
            (logger, subscription, role, silence),
            static state => state.logger.LogInformation(
                "Google Pub/Sub: a streaming pull works again on {Subscription} ({Role}), after {Duration}.",
                state.subscription,
                state.role,
                state.silence));
    }

    private void Fails(Exception? error)
    {
        TimeSpan silence;
        lock (_gate)
        {
            silence = _workedAt is { } workedAt ? Since(workedAt) : TimeSpan.Zero;
            if (_reported || silence < WorthAWarning)
                return;

            _reported = true;
        }

        SafeLog.Try(
            (logger, error, subscription, role, silence),
            static state => state.logger.LogWarning(
                state.error,
                "Google Pub/Sub: no streaming pull has worked on {Subscription} ({Role}) for {Duration}, so nothing is received. The client library goes on trying by itself. Check the connection to Pub/Sub and the credentials.",
                state.subscription,
                state.role,
                state.silence));
    }

    /// <summary>One streaming pull, from its opening to its end.</summary>
    internal sealed class Pull(PullWatch watch)
    {
        private const long NotSent = long.MinValue;

        private long _sentAt = NotSent;
        private volatile bool _answered;
        private int _ended;

        /// <summary>The client's first request, or one of its keep-alives, has gone out.</summary>
        public void Sent()
        {
            if (Volatile.Read(ref _sentAt) == NotSent)
                Volatile.Write(ref _sentAt, watch.Now());
            else if (HasLasted)
                watch.Works();
        }

        /// <summary>The service has answered; <paramref name="keepAlive"/>: with no message in it.</summary>
        public void Answered(bool keepAlive)
        {
            if (keepAlive)
                watch._answersKeepAlives = true;
            _answered = true;
            watch.Works();
        }

        /// <summary>
        /// The pull has ended, with <paramref name="error"/> if there was one, and not because the client was
        /// stopped. Only the first call counts.
        /// </summary>
        public void Ended(Exception? error)
        {
            if (Interlocked.Exchange(ref _ended, 1) != 0 || _answered)
                return;

            if (HasLasted)
                watch.Works();
            else
                watch.Fails(error);
        }

        /// <summary>Open for a while without an answer, from a service that need not give one.</summary>
        private bool HasLasted
            => !watch._answersKeepAlives
                && Volatile.Read(ref _sentAt) is var sentAt and not NotSent
                && watch.Since(sentAt) >= LongEnough;
    }
}
