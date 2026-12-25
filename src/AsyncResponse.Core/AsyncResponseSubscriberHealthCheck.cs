using Microsoft.Extensions.Diagnostics.HealthChecks;

namespace AsyncResponse;

/// <summary>
/// Whether the subscribers of this host receive. One that its broker refuses goes on trying for as long as the process
/// lives, and one whose connection is gone for good does not even do that. From outside, both look like a quiet queue.
/// <para>
/// It reads what they report to <see cref="SubscriberStates"/> and asks no server, so a probe is answered at once, also
/// while the broker is away.
/// </para>
/// </summary>
internal sealed class AsyncResponseSubscriberHealthCheck(SubscriberStates _states, TimeSpan _maxSilence) : IHealthCheck
{
    /// <inheritdoc />
    public Task<HealthCheckResult> CheckHealthAsync(HealthCheckContext context, CancellationToken cancellationToken = default)
    {
        var data = new Dictionary<string, object>();
        var findings = new List<string>();
        var needsRestart = false;
        foreach (var state in _states.All)
        {
            var subscriber = $"{state.Transport} {state.Role} subscriber of '{state.Source}'";
            var condition = state.Condition;
            var since = state.InThisConditionFor;
            var lasting = TimeSpan.FromSeconds(Math.Round(since.TotalSeconds));
            var waiting = state.CountWaitingFlows?.Invoke() ?? 0;

            // Text only, which every application can write as JSON, a trimmed one included.
            data[$"{state.Transport} {state.Role}"] = $"{condition} for {lasting} ('{state.Source}', {waiting} flows waiting)";

            if (condition is SubscriberCondition.GivenUp)
            {
                needsRestart = true;
                findings.Add($"The {subscriber} has given up and receives nothing more. Restart this process.");
            }
            else if (condition is SubscriberCondition.Starting or SubscriberCondition.Failing && since > _maxSilence)
            {
                findings.Add($"The {subscriber} has received nothing for {lasting} and goes on trying. Its log lines name the reason.");
            }

            if (state.WaitingLimit is { } limit and > 0 && waiting > limit)
            {
                findings.Add(
                    $"{waiting} durable flows wait in the {subscriber}, more than the {limit} it is set up for (MaxWaitingJobs, or how many messages the broker hands out at once), " +
                    "which slows the jobs behind them down, or stops them where the broker hands out no more. Add replicas, or raise that number.");
            }
        }

        return Task.FromResult(findings.Count == 0
            ? HealthCheckResult.Healthy(data.Count == 0 ? "No AsyncResponse subscriber runs in this host." : "The AsyncResponse subscribers of this host receive.", data)
            : new HealthCheckResult(needsRestart ? HealthStatus.Unhealthy : context.Registration.FailureStatus, string.Join(' ', findings), data: data));
    }
}
