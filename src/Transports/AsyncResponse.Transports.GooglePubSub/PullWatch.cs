using Microsoft.Extensions.Logging;

namespace AsyncResponse.Transports.GooglePubSub;

/// <summary>
/// Notices when none of a subscription's streaming pulls works. The client library opens a pull that has
/// failed again by itself, for about 47 minutes before it gives up, or without an end where every attempt
/// takes long, and tells nobody: the subscriber looks healthy and receives nothing.
/// <para>
/// One per subscriber service, for all its connections and across the clients it builds. It has no timer of
/// its own: it looks whenever a pull ends, is answered or is kept alive. What it sees also goes into the
/// subscriber's <paramref name="state"/>.
/// </para>
/// </summary>
internal sealed class PullWatch(ILogger logger, string subscription, string role, TimeProvider clock, SubscriberState? state = null)
{
    /// <summary>How long no pull has worked before that is worth a warning. Shorter interruptions are routine.</summary>
    private static readonly TimeSpan WorthAWarning = TimeSpan.FromMinutes(1);

    /// <summary>A pull still open after this long has been accepted: a refusal comes with the first answer.</summary>
    private static readonly TimeSpan LongEnough = TimeSpan.FromSeconds(10);

    private readonly object _gate = new();
    private long? _workedAt; // until a pull has worked: when the first one was opened
    private LogLevel? _reported; // at which level the silence has been reported
    private int _working; // how many of the open pulls work
    private bool _stopped;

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

    /// <summary>The subscriber stops. How its pulls end from here on says nothing about the service.</summary>
    public void Stop()
    {
        lock (_gate)
        {
            _stopped = true;
            state?.Paused();
        }
    }

    private long Now() => clock.GetTimestamp();

    private TimeSpan Since(long timestamp) => clock.GetElapsedTime(timestamp);

    private void Works(Pull pull)
    {
        var now = Now();
        TimeSpan silence;
        lock (_gate)
        {
            if (pull is { IsWorking: false, IsOver: false })
            {
                pull.IsWorking = true;
                _working++;
            }

            if (!_stopped)
                state?.Receiving();

            silence = clock.GetElapsedTime(_workedAt ?? now, now);
            _workedAt = now;
            if (_reported is null)
                return;

            _reported = null;
        }

        SafeLog.Try(
            (logger, subscription, role, silence),
            static state => state.logger.LogInformation(
                "Google Pub/Sub: a streaming pull works again on {Subscription} ({Role}), after {Duration}.",
                state.subscription,
                state.role,
                state.silence));
    }

    /// <summary>The pull is over, and the client opens another one.</summary>
    private void Closes(Pull pull)
    {
        lock (_gate)
        {
            pull.IsOver = true;
            if (!pull.IsWorking)
                return;

            pull.IsWorking = false;
            _working--;
        }
    }

    private void Fails(Exception? error)
    {
        TimeSpan silence;
        LogLevel level;
        lock (_gate)
        {
            // One refused pull is no news while another one receives.
            if (_working == 0 && !_stopped)
                state?.Failed();

            silence = _workedAt is { } workedAt ? Since(workedAt) : TimeSpan.Zero;
            level = silence >= SubscriberSupervisor.LongOutage ? LogLevel.Error : LogLevel.Warning;
            if (silence < WorthAWarning || _reported >= level)
                return;

            _reported = level;
        }

        SafeLog.Try(
            (logger, level, error, subscription, role, silence),
            static state => state.logger.Log(
                state.level,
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

        // Both belong to the watch, under its lock.
        internal bool IsWorking;
        internal bool IsOver;

        /// <summary>The client's first request, or one of its keep-alives, has gone out.</summary>
        public void Sent()
        {
            if (Volatile.Read(ref _sentAt) == NotSent)
                Volatile.Write(ref _sentAt, watch.Now());
            else if (HasLasted)
                watch.Works(this);
        }

        /// <summary>The service has answered; <paramref name="keepAlive"/>: with no message in it.</summary>
        public void Answered(bool keepAlive)
        {
            if (keepAlive)
                watch._answersKeepAlives = true;
            _answered = true;
            watch.Works(this);
        }

        /// <summary>
        /// The pull has ended, with <paramref name="error"/> if there was one, and not because the client was
        /// stopped. Only the first call counts.
        /// </summary>
        public void Ended(Exception? error)
        {
            if (Interlocked.Exchange(ref _ended, 1) != 0)
                return;

            if (!_answered)
            {
                if (HasLasted)
                    watch.Works(this);
                else
                    watch.Fails(error);
            }

            watch.Closes(this);
        }

        /// <summary>The client itself has ended the pull, because it stops or is replaced. That says nothing about the service.</summary>
        public void Dropped()
        {
            if (Interlocked.Exchange(ref _ended, 1) == 0)
                watch.Closes(this);
        }

        /// <summary>Open for a while without an answer, from a service that need not give one.</summary>
        private bool HasLasted
            => !watch._answersKeepAlives
                && Volatile.Read(ref _sentAt) is var sentAt and not NotSent
                && watch.Since(sentAt) >= LongEnough;
    }
}
