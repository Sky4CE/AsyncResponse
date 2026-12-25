using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

namespace AsyncResponse.Transports;

// Shared source for every transport's worker subscriber: each csproj that uses it pulls this file in
// via <Compile Include="..\Shared\WorkerIntakeGate.cs" />, so it compiles INTO each provider
// assembly, like SubscriberSupervisor.cs.

/// <summary>
/// When a WORKER subscriber may take deliveries: from the moment the whole application has started until its stop
/// begins.
/// <para>
/// Not before <see cref="IHostApplicationLifetime.ApplicationStarted"/>: the host starts its services one after the
/// other, and when a later one fails the process ends in the middle of the jobs that were taken by then. Each of them
/// would lose a delivery attempt at every restart of a broken deploy, until the healthy ones among them are dead
/// letters.
/// </para>
/// <para>
/// Not after <see cref="IHostApplicationLifetime.ApplicationStopping"/>. Once
/// <see cref="IHostApplicationLifetime.ApplicationStopping"/> fires, the durable-flow engine hands an
/// in-process timer over (checkpoint, immediate wake-up, acknowledge) and hands back — throws
/// <see cref="DurableFlowInterruptedException"/> — any timer or lease wait that STARTS on this host.
/// A delivery this host takes after that point therefore runs at most up to its first such wait and
/// is handed back again: under ack-after-handler a spent delivery attempt and a lock held until it
/// lapses; under early ACK a wake-up already settled at enqueue, turned into a dead-letter copy (or
/// lost, where the transport has no dead-letter destination). The worker subscribers are registered
/// first and so stop last. In the gap between ApplicationStopping and their own stop — the web host's
/// drain, the response subscriber's stop — this host would take, and hand back, the very wake-ups its
/// own hand-overs have just published for a live replica. Taking nothing new from ApplicationStopping
/// on leaves them to that replica. Worker role only: a response subscriber keeps delivering to the
/// waiters host stop deliberately does not interrupt. Without a registered lifetime the gate never
/// closes — and nothing needs it to, since the engine hands back only on ApplicationStopping.
/// </para>
/// </summary>
internal sealed class WorkerIntakeGate
{
    /// <summary>After this long the log says why no job is taken yet: a hosted service may be waiting for one.</summary>
    private static readonly TimeSpan LongStart = TimeSpan.FromSeconds(30);

    private readonly CancellationToken _hostStarted;
    private readonly CancellationToken _hostStopping;

    public WorkerIntakeGate(IHostApplicationLifetime? hostLifetime, SubscriberStates? states = null)
    {
        _hostStopping = hostLifetime?.ApplicationStopping ?? CancellationToken.None;
        _hostStarted = states is { TakesJobsBeforeHostStarted: true }
            ? CancellationToken.None
            : hostLifetime?.ApplicationStarted ?? CancellationToken.None;
    }

    /// <summary>
    /// Completes once the application has started, or when <paramref name="stoppingToken"/> trips first. To be awaited
    /// before the subscriber connects. Completes at once without a registered lifetime. Never throws.
    /// </summary>
    public async Task WaitUntilOpenAsync(SubscriberState? state, ILogger logger, TimeProvider clock, CancellationToken stoppingToken)
    {
        if (!_hostStarted.CanBeCanceled || _hostStarted.IsCancellationRequested)
            return;

        state?.Paused();
        using var opens = CancellationTokenSource.CreateLinkedTokenSource(_hostStarted, stoppingToken);
        await Task.Delay(LongStart, clock, opens.Token).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
        if (!opens.IsCancellationRequested)
        {
            SafeLog.Try(logger, static logger => logger.LogWarning(
                "No worker jobs are taken before the application has started, and it has been starting for {Time}. If one of its hosted services waits for the result of a job in StartAsync, set {Option} to true.",
                LongStart,
                $"{nameof(AsyncResponseOptions)}.{nameof(AsyncResponseOptions.TakeJobsBeforeHostStarted)}"));
            await Task.Delay(Timeout.InfiniteTimeSpan, opens.Token).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
        }

        if (!stoppingToken.IsCancellationRequested)
            state?.Starting();
    }

    /// <summary>True once host stop has begun: take no new delivery.</summary>
    public bool IsClosed => _hostStopping.IsCancellationRequested;

    /// <summary>
    /// Fires when host stop begins — for a loop parked in a receive, a poll delay or a backpressure
    /// wait that must stop taking deliveries at once rather than at its own stop.
    /// </summary>
    public CancellationToken HostStopping => _hostStopping;
}
