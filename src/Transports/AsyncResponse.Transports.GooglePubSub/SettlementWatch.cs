using Grpc.Core;
using Microsoft.Extensions.Logging;

namespace AsyncResponse.Transports.GooglePubSub;

/// <summary>
/// Says so when Pub/Sub does not take a subscription's acknowledgements, or its extensions of ack deadlines. The client
/// library repeats each of them for a while (<see cref="GooglePubSubSubscriberService.CreateSubscriberBuilder"/>), drops
/// it then, and tells nobody: the message comes again, and its job runs a second time.
/// </summary>
internal sealed class SettlementWatch(ILogger logger, string subscription, string role, TimeProvider clock)
{
    /// <summary>How long calls have to fail before that is worth a warning. A blip is over by then, and nothing is lost.</summary>
    private static readonly TimeSpan WorthAWarning = TimeSpan.FromSeconds(5);

    public Calls Acknowledgements { get; } = new(clock, (error, failing) => SafeLog.Try(
        (logger, subscription, role, error, failing),
        static state => state.logger.LogWarning(
            state.error,
            "Google Pub/Sub does not take the acknowledgements of {Subscription} ({Role}); they have been failing for {Duration}. Each is repeated for half a minute. A message that is not acknowledged by then is delivered again and handled once more. Check the connection to Pub/Sub, and that the credentials may consume the subscription.",
            state.subscription,
            state.role,
            state.failing)));

    public Calls Extensions { get; } = new(clock, (error, failing) => SafeLog.Try(
        (logger, subscription, role, error, failing),
        static state => state.logger.LogWarning(
            state.error,
            "Google Pub/Sub does not extend the ack deadlines of {Subscription} ({Role}); the calls have been failing for {Duration}. A message whose deadline is over is delivered again while its handler still runs. Check the connection to Pub/Sub, and that the credentials may consume the subscription.",
            state.subscription,
            state.role,
            state.failing)));

    /// <summary>The calls of one kind.</summary>
    internal sealed class Calls(TimeProvider clock, Action<RpcException, TimeSpan> warn)
    {
        private readonly RenewalFailures _warnings = new();
        private readonly object _gate = new();
        private long? _failingSince;
        private volatile bool _isFailing;

        /// <summary>Passes on how one try of a call ends, and takes note of it.</summary>
        public async Task<T> WatchAsync<T>(Task<T> call, CancellationToken givenUp)
        {
            var started = clock.GetTimestamp();
            try
            {
                var response = await call.ConfigureAwait(false);
                if (_isFailing)
                    Works();
                return response;
            }
            catch (RpcException ex) when (!givenUp.IsCancellationRequested)
            {
                Fails(ex, started);
                throw;
            }
        }

        private void Works()
        {
            lock (_gate)
            {
                _failingSince = null;
                _isFailing = false;
            }
        }

        private void Fails(RpcException error, long started)
        {
            // Of a message that Pub/Sub has handed to somebody else by now: with exactly-once delivery it says so.
            if (error.StatusCode is StatusCode.FailedPrecondition)
                return;

            TimeSpan failing;
            lock (_gate)
            {
                _isFailing = true;
                failing = clock.GetElapsedTime(_failingSince ??= started);
            }

            // What cannot be repeated is lost at once.
            var isRepeated = error.StatusCode is StatusCode.Unavailable or StatusCode.DeadlineExceeded;
            if ((!isRepeated || failing >= WorthAWarning) && _warnings.IsToBeWarnedAbout(clock))
                warn(error, failing);
        }
    }
}
