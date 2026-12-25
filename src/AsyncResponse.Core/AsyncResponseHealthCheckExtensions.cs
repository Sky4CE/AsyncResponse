using AsyncResponse;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Diagnostics.HealthChecks;

namespace Microsoft.Extensions.DependencyInjection;

/// <summary>
/// Health-check registration for AsyncResponse. This is the one feature deliberately added on the
/// health-checks pipeline rather than the fluent <c>AddAsyncResponse()</c> builder, because it
/// belongs to <c>AddHealthChecks()</c>.
/// </summary>
public static class AsyncResponseHealthCheckExtensions
{
    /// <summary>
    /// Adds the <see cref="AsyncResponseRecoveryHealthCheck"/> to the health-check pipeline. It
    /// reads the watchdog's cached snapshot (probes never touch the recovery store) and reports at
    /// most <c>Degraded</c> — stale flows are an operator signal, not process ill-health, so keep
    /// <c>Degraded</c> mapped to HTTP 200 on readiness endpoints (the ASP.NET Core default). The
    /// watchdog itself runs by default once <c>AddAsyncResponse()</c> is registered.
    /// </summary>
    public static IHealthChecksBuilder AddAsyncResponseRecoveryCheck(
        this IHealthChecksBuilder builder,
        string name = "async-response-recovery",
        IEnumerable<string>? tags = null)
    {
        builder.Services.TryAddSingleton<AsyncResponseWatchdogState>();
        builder.Add(new HealthCheckRegistration(
            name,
            // Pass the engine clock: the watchdog stamps ScanCompletedUtc from it, and the staleness
            // math is meaningless (negative or permanently tripped) if the two sides read different clocks.
            provider => new AsyncResponseRecoveryHealthCheck(provider.GetRequiredService<AsyncResponseWatchdogState>(), provider.GetService<TimeProvider>()),
            failureStatus: HealthStatus.Degraded,
            tags));

        return builder;
    }

    /// <summary>
    /// Adds a health check over the subscribers of this host, which take worker jobs and responses from the broker or the
    /// database of the transport. It reads what they report themselves and asks no server.
    /// <para>
    /// It reports <paramref name="failureStatus"/> when a subscriber has not received for longer than
    /// <paramref name="maxSilence"/> although it tries, or when more durable flows wait in one than its
    /// <c>MaxWaitingJobs</c>. One that asks for nothing does not count: before the application has started, while it stops,
    /// or while long work has taken all its places. It reports <see cref="HealthStatus.Unhealthy"/>, whatever
    /// <paramref name="failureStatus"/> says, when a subscriber has given up and only a restart of the process helps.
    /// </para>
    /// <para>
    /// So it suits a liveness endpoint, where ASP.NET Core answers <c>Degraded</c> with 200 and <c>Unhealthy</c> with 503.
    /// Leave <paramref name="failureStatus"/> as it is there: a restart cures no outage of the broker, and with
    /// <c>Unhealthy</c> one would restart every replica.
    /// </para>
    /// </summary>
    /// <param name="builder">The health checks of the application.</param>
    /// <param name="name">The name of the check.</param>
    /// <param name="failureStatus">What it reports for a subscriber that a restart does not help.</param>
    /// <param name="maxSilence">How long a subscriber may go without an answer from its broker. Positive; one minute by default.</param>
    /// <param name="tags">Tags to choose the check by.</param>
    public static IHealthChecksBuilder AddAsyncResponseSubscriberCheck(
        this IHealthChecksBuilder builder,
        string name = "async-response-subscribers",
        HealthStatus failureStatus = HealthStatus.Degraded,
        TimeSpan? maxSilence = null,
        IEnumerable<string>? tags = null)
    {
        var silence = maxSilence ?? TimeSpan.FromMinutes(1);
        ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(silence, TimeSpan.Zero, nameof(maxSilence));

        builder.Services.TryAddSingleton<SubscriberStates>();
        builder.Add(new HealthCheckRegistration(
            name,
            provider => new AsyncResponseSubscriberHealthCheck(provider.GetRequiredService<SubscriberStates>(), silence),
            failureStatus,
            tags));

        return builder;
    }
}
