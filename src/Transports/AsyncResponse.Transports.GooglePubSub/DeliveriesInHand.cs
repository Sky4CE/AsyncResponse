using Google.Cloud.PubSub.V1;
using Microsoft.Extensions.Logging;

namespace AsyncResponse.Transports.GooglePubSub;

/// <summary>
/// Counts what the client library has handed over and not got back yet. It counts the same against
/// <see cref="GooglePubSubSubscriberOptions.MaxOutstandingMessages"/> and
/// <see cref="GooglePubSubSubscriberOptions.MaxOutstandingBytes"/>, and hands over nothing more while one of them is used up:
/// with as many durable flows waiting for days, the queue behind them stands still for days, and nothing tells of it but this.
/// Each client counts for itself, so what an ended one has handed over takes no place in the next.
/// </summary>
/// <param name="logger">The subscriber's.</param>
/// <param name="subscription">The subscription, for the log.</param>
/// <param name="role">The subscriber's role.</param>
/// <param name="options">The subscriber's.</param>
/// <param name="clock">The clock that the looks run on.</param>
internal sealed class DeliveriesInHand(
    ILogger logger,
    string subscription,
    GooglePubSubSubscriberRole role,
    GooglePubSubSubscriberOptions options,
    TimeProvider clock)
{
    /// <summary>How long nothing more has been handed over before that is worth a warning. A busy subscriber has room now and then.</summary>
    private static readonly TimeSpan WorthAWarning = TimeSpan.FromMinutes(1);

    private static readonly TimeSpan BetweenWarnings = TimeSpan.FromHours(1);

    /// <summary>What the client counts besides the message itself: the id it is acknowledged by.</summary>
    private const int AckIdBytes = 200;

    private readonly object _gate = new();
    private readonly HashSet<DeliverySlot> _slots = [];

    /// <summary>Trips when nobody need look any more. Never disposed: without a timer it holds nothing to release.</summary>
    private readonly CancellationTokenSource _over = new();
    private int _client;
    private long _count;
    private long _bytes;
    private long? _fullSince;
    private bool _looks;

    /// <summary>The size of <paramref name="message"/> as the client counts it, as nearly as it can be told.</summary>
    public static long SizeOf(PubsubMessage message) => message.CalculateSize() + AckIdBytes;

    /// <summary>How many deliveries only wait in this process, whichever client has handed them over.</summary>
    public int CountWaiting()
    {
        lock (_gate)
            return Waiting();
    }

    /// <summary>Another client begins, with nothing handed over yet.</summary>
    public void BeginClient()
    {
        lock (_gate)
        {
            _client++;
            _count = _bytes = 0;
            _fullSince = null;
        }
    }

    /// <summary>Returns the client that has handed it over, for <see cref="Remove"/>.</summary>
    public int Add(long bytes, DeliverySlot slot)
    {
        lock (_gate)
        {
            _count++;
            _bytes += bytes;
            _slots.Add(slot);
            if (_fullSince is not null || !IsFull)
                return _client;

            _fullSince = clock.GetTimestamp();
            if (_looks)
                return _client;

            _looks = true;

            // Not on the context of the delivery that has filled it, which would be kept for as long as this goes on.
            ThreadPool.UnsafeQueueUserWorkItem(static state => _ = ((DeliveriesInHand)state!).LookAsync(), this);
            return _client;
        }
    }

    public void Remove(int client, long bytes, DeliverySlot slot)
    {
        lock (_gate)
        {
            _slots.Remove(slot);
            if (client != _client)
                return;

            _count--;
            _bytes -= bytes;
            if (!IsFull)
                _fullSince = null;
        }
    }

    /// <summary>The subscriber stops, and takes nothing more on purpose.</summary>
    public void StopLooking() => _over.Cancel();

    private bool IsFull => _count >= options.MaxOutstandingMessages || _bytes >= options.MaxOutstandingBytes;

    private int Waiting()
    {
        var waiting = 0;
        foreach (var slot in _slots)
        {
            if (slot.OnlyWaits)
                waiting++;
        }

        return waiting;
    }

    /// <summary>Looks from the moment on when there is no room until a look finds some. Never throws.</summary>
    private async Task LookAsync()
    {
        var pause = WorthAWarning;
        while (true)
        {
            await Task.Delay(pause, clock, _over.Token).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);

            (long Count, long Bytes, int Waiting, bool ByCount, TimeSpan For) full;
            lock (_gate)
            {
                if (_over.IsCancellationRequested || _fullSince is not { } since)
                {
                    _looks = false;
                    return;
                }

                var duration = clock.GetElapsedTime(since);
                if (duration < WorthAWarning)
                {
                    pause = WorthAWarning - duration;
                    continue;
                }

                full = (_count, _bytes, Waiting(), _count >= options.MaxOutstandingMessages, duration);
            }

            // With jobs that merely run for long the option does what it is for: it limits how many do.
            pause = BetweenWarnings;
            SafeLog.Try(
                (logger, subscription, role, options, full),
                static state => state.logger.Log(
                    state.full.Waiting > 0 ? LogLevel.Warning : LogLevel.Information,
                    "Pub/Sub has handed out nothing more to this process from subscription {Subscription} for {Duration}: {Count} message(s) of {Bytes} bytes are in hand, as many as {Option} ({Limit}) allows. {Waiting} {Waiters} wait in this process. Raise the option, or add replicas.",
                    state.subscription,
                    state.full.For,
                    state.full.Count,
                    state.full.Bytes,
                    $"{GooglePubSubMessageDispatcher.OptionOf(state.role)}.{(state.full.ByCount ? nameof(GooglePubSubSubscriberOptions.MaxOutstandingMessages) : nameof(GooglePubSubSubscriberOptions.MaxOutstandingBytes))}",
                    state.full.ByCount ? state.options.MaxOutstandingMessages : state.options.MaxOutstandingBytes,
                    state.full.Waiting,
                    state.role is GooglePubSubSubscriberRole.Worker ? "durable flow(s)" : "recovery callback(s)"));
        }
    }
}
