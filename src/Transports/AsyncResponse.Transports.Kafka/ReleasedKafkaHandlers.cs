using Microsoft.Extensions.Logging;
using System.Collections.Concurrent;

namespace AsyncResponse.Transports.Kafka;

/// <summary>
/// The handlers of one subscriber that still run although it no longer settles their messages: a
/// rebalance took the partition, or the consumer that handed the message out has been rebuilt. Somebody
/// else runs those messages again, but a run that has begun is not to be cut off in the middle. So the
/// subscriber's stop waits for it too, after its consumer has left the group. One instance per hosted
/// subscriber: a handler can outlive the supervised attempt, and the dispatcher, it was started in.
/// </summary>
internal sealed class ReleasedKafkaHandlers(ILogger logger)
{
    private readonly ConcurrentDictionary<Task, (KafkaDelivery Delivery, string Redelivery)> _running = new();

    /// <summary>Keeps a handler that still runs. <paramref name="redelivery"/> says, for the log, who runs its message again.</summary>
    public void Add(Task settlement, KafkaDelivery delivery, string redelivery)
    {
        _running[settlement] = (delivery, redelivery);
        _ = settlement.ContinueWith(
            static (ended, running) => ((ConcurrentDictionary<Task, (KafkaDelivery, string)>)running!).TryRemove(ended, out _),
            _running,
            CancellationToken.None,
            TaskContinuationOptions.ExecuteSynchronously,
            TaskScheduler.Default);
    }

    /// <summary>
    /// The subscriber's stop: returns once all of them have ended, or once the host no longer waits. Never
    /// throws. Each one's outcome has been logged by then.
    /// </summary>
    public async Task WaitAsync(string topic, CancellationToken hostGaveUp)
    {
        var running = _running.Keys.ToArray();
        if (running.Length == 0)
            return;

        if (!hostGaveUp.IsCancellationRequested)
        {
            SafeLog.Try((Logger: logger, Topic: topic, Count: running.Length), static state => state.Logger.LogInformation(
                "The Kafka subscriber for {Topic} has left its consumer group. Its stop still waits for {Count} running handler(s) whose messages it does not settle any more.",
                state.Topic,
                state.Count));
        }

        try
        {
            await Task.WhenAll(running).WaitAsync(hostGaveUp).ConfigureAwait(false);
        }
        catch (Exception)
        {
            // One of them failed or was cancelled, which is logged where it was released; or the host's
            // time is over.
        }

        Abandon();
    }

    /// <summary>The host no longer waits: names every handler the process is about to end under, each one once.</summary>
    public void Abandon()
    {
        foreach (var (settlement, handler) in _running)
        {
            if (settlement.IsCompleted || !_running.TryRemove(settlement, out _))
                continue;

            SafeLog.Try((Logger: logger, handler.Delivery, handler.Redelivery), static state => state.Logger.LogWarning(
                "Abandoning detached Kafka handler for {Topic}[{Partition}]@{Offset}: still running when the time for the subscriber's stop was over; {Redelivery}.",
                state.Delivery.Topic,
                state.Delivery.Partition,
                state.Delivery.Offset,
                state.Redelivery));
        }
    }
}
