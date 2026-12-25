using Microsoft.Extensions.Logging;

namespace AsyncResponse.Transports;

// Shared source for every transport's outer BackgroundService.ExecuteAsync supervise-and-retry
// loop: each csproj pulls this file in via <Compile Include="..\Shared\SubscriberSupervisor.cs" />,
// so it compiles INTO each provider assembly. Per-transport setup that must run once before the
// loop starts (topology warnings, resolving a queue/subscription name) stays in the caller, ahead
// of the call into RunAsync below; only the retry-with-backoff loop shape is shared.

/// <summary>
/// Runs a subscriber's connect-and-consume operation with retry-with-backoff on failure. Any
/// exception observed once host shutdown has been requested exits quietly — the cancellation
/// itself, and equally the ObjectDisposed/connection-closed errors broker clients raise when the
/// stop tears a connection down mid-consume; any other exception — including a cancellation NOT
/// caused by host shutdown, e.g. a transport-internal timeout — increments the failure count, asks
/// the caller-supplied delay policy how long to wait, reports the retry through the caller-supplied
/// callback, and waits before trying again. The count is of CONSECUTIVE failures: a run that stayed
/// up at least as long as the longest retry delay the policy can produce before failing starts the
/// count over.
/// </summary>
internal static class SubscriberSupervisor
{
    /// <summary>
    /// From here on a series of failures is no blip. Its log lines turn from Warning into Error, which is what alerts
    /// look at: a subscriber that is refused for good, by a changed password say, fails in no other way.
    /// </summary>
    internal static readonly TimeSpan LongOutage = TimeSpan.FromMinutes(3);

    /// <summary>
    /// Runs <paramref name="run"/> until it completes or <paramref name="stoppingToken"/> requests
    /// shutdown. <paramref name="delayPolicy"/> receives the 1-based consecutive-failure count and
    /// returns how long to wait before the next attempt; <paramref name="logRetry"/> renders the
    /// per-transport log line for that wait. <paramref name="healthyRunThreshold"/> — the longest
    /// delay the policy can actually produce (<c>AsyncResponseRetry.MaxAttainableDelay</c>: the
    /// configured maximum, or the base times the backoff's 1024× multiplier cap when that is lower)
    /// — is the healthy-run threshold: a run that lasted at least that long before it failed starts
    /// the count over. It is passed, not asked of the policy. Every transport's policy is the
    /// half-jittered <c>AsyncResponseRetry.Backoff</c>, whose answer for any failure count is only
    /// a sample in [max/2, max], and a threshold drawn from it could reset the streak for runs that
    /// die well short of the maximum. <paramref name="timeProvider"/> clocks both the run and the
    /// wait (a test seam; the system clock when omitted). <paramref name="state"/> hears of every failure; that the
    /// subscriber receives again is for the loop inside <paramref name="run"/> to say, and without that no run ends an outage.
    /// </summary>
    public static async Task RunAsync(
        Func<CancellationToken, Task> run,
        CancellationToken stoppingToken,
        Func<int, TimeSpan> delayPolicy,
        Action<LogLevel, Exception, TimeSpan> logRetry,
        TimeSpan healthyRunThreshold,
        TimeProvider? timeProvider = null,
        SubscriberState? state = null)
    {
        var clock = timeProvider ?? TimeProvider.System;
        var failures = 0;
        long? failingSince = null;
        while (!stoppingToken.IsCancellationRequested)
        {
            var startedAt = clock.GetTimestamp();
            try
            {
                await run(stoppingToken).ConfigureAwait(false);
                return;
            }
            catch (Exception) when (stoppingToken.IsCancellationRequested)
            {
                // Shutdown. Not only the OperationCanceledException: a client whose connection the
                // stop just closed throws its own ObjectDisposed/AlreadyClosed/connection error
                // instead. Without an arm for that shape it would escape ExecuteAsync and fault the
                // BackgroundService (a critical "BackgroundService failed" log, and StopApplication
                // under the default behavior) on every clean redeploy.
                return;
            }
            catch (Exception ex)
            {
                // Consecutive, not lifetime: a subscriber runs for weeks, and with a count that only
                // ever grows, a handful of unrelated blips spread over that time would pin EVERY
                // later reconnect at the policy's longest delay, for the rest of the process's life:
                // a one-second broker failover would then cost the full maximum on every replica. A
                // run that outlived the longest delay the policy can impose was healthy, so this
                // failure starts a new streak. (A run that merely took that long to fail — a
                // black-holed connect — resets too, harmlessly: its own duration already paces the
                // retries.)
                var lasted = clock.GetElapsedTime(startedAt) >= healthyRunThreshold;
                if (lasted)
                    failures = 0;
                failures++;

                // The level does not start over after a run that has only taken long to fail. Behind a firewall that
                // swallows every packet each one does, and the outage would never be an Error. It does after a run that
                // has waited for room (Starting again): for so long nobody asked the broker for anything.
                if (failingSince is null || (lasted && state is null or { Condition: SubscriberCondition.Receiving or SubscriberCondition.Starting }))
                    failingSince = clock.GetTimestamp();
                var level = clock.GetElapsedTime(failingSince.Value) >= LongOutage ? LogLevel.Error : LogLevel.Warning;
                var retryDelay = delayPolicy(failures);
                state?.Failed();

                // SafeLog: a logging provider that throws (MEL rethrows a provider's failure) would
                // turn this retry's log line into an exception out of the loop. The
                // BackgroundService would fault, stopping the host under the default behavior and
                // leaving the subscriber dead under Ignore, for a failure the loop exists to ride
                // out.
                SafeLog.Try((LogRetry: logRetry, Level: level, Error: ex, Delay: retryDelay), static s => s.LogRetry(s.Level, s.Error, s.Delay));
                await Task.Delay(retryDelay, clock, stoppingToken).ConfigureAwait(false);
            }
        }
    }
}
