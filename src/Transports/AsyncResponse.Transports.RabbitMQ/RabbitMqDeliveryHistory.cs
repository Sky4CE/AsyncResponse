using System.Collections;
using System.Text;

namespace AsyncResponse.Transports.RabbitMQ;

/// <summary>
/// What the broker says about the earlier deliveries of a message. RabbitMQ counts what it hands to a
/// consumer, not what the consumer starts; and only a quorum queue counts at all. A classic queue just marks
/// the message as <c>redelivered</c>, after its first return as after its hundredth.
/// </summary>
/// <param name="Deaths">How often this queue has dead-lettered the message after a delivery, from <c>x-death</c>.</param>
/// <param name="Deliveries">How often a quorum queue has handed the message out before; 0 on a classic queue.</param>
/// <param name="Redelivered">It was handed out before without being settled.</param>
/// <param name="EarlierRuns">What of that is held against it before it runs (<see cref="EarlierRunsHeader"/>).</param>
/// <param name="IsCopy">It is a copy that this package has made to take the place of a delivery.</param>
/// <param name="EarlierDeliveries">What the queue had counted before this copy of it was made (<see cref="EarlierDeliveriesHeader"/>).</param>
internal readonly record struct RabbitMqDeliveryHistory(
    long Deaths,
    long Deliveries,
    bool Redelivered,
    long EarlierRuns = 0,
    bool IsCopy = false,
    long EarlierDeliveries = 0)
{
    /// <summary>
    /// Set on a copy that takes the place of a delivery, because the broker counts the copy's deliveries from the start: how many
    /// runs of the flow it wakes had to be given a copy, the one that goes on included. For a message that had not been started
    /// its returns.
    /// </summary>
    internal const string EarlierRunsHeader = "AR-Earlier-Runs";

    /// <summary>
    /// Set on every copy as well: how often the message had been delivered before, the delivery included whose run goes on. A
    /// handler that has failed is judged by these too (<see cref="Attempt"/>), or each copy would give it all its attempts once
    /// more. They are not held against a message before it runs: another job may have sent it back each time.
    /// </summary>
    internal const string EarlierDeliveriesHeader = "AR-Earlier-Deliveries";

    /// <summary>The number of earlier deliveries a quorum queue tells; from RabbitMQ 4.3 only of those that failed.</summary>
    internal const string DeliveryCountHeader = "x-delivery-count";

    /// <summary>
    /// From RabbitMQ 4.3 the number of all earlier deliveries, with those a consumer requeued by
    /// <c>basic.nack</c>, as this package does, and those that ran into <c>consumer_timeout</c>.
    /// </summary>
    internal const string AcquiredCountHeader = "x-acquired-count";

    /// <summary>
    /// From how many returns on a quorum queue's count speaks against a job without any other evidence. The queue
    /// counts what it hands out, not what is started: a deploy or a lost connection returns the jobs still waiting
    /// their turn as well, and a job that kills its process, or runs into <c>consumer_timeout</c>, returns those behind
    /// it, which then move up by one. So a healthy job can collect as many returns as there are places in the prefetch
    /// window, and a few more by deploys. Past that the job itself is the likeliest reason. At most
    /// twenty, however large the window: that many a quorum queue of RabbitMQ 4.0 to 4.2 allows by itself, and past its own
    /// limit it drops the message without a word.
    /// </summary>
    internal static int ReturnsThatSpeakForThemselves(int prefetchCount) => Math.Clamp(prefetchCount + 2, 10, 20);

    /// <summary>The attempts this very job is known to have had: those it was dead-lettered for, and the last delivery if nobody settled it.</summary>
    private long OwnAttempts => Deaths + (Redelivered ? 1 : 0);

    /// <summary>
    /// How many attempts the message may have had. The larger count, not the sum: from RabbitMQ 4.0 a quorum queue
    /// sends its count along when it dead-letters a message, so one that came back through the dead-letter exchange
    /// shows the same delivery in both.
    /// </summary>
    public long PriorAttempts => Math.Max(Deliveries, OwnAttempts);

    /// <summary>
    /// Whether a job with a cap of <paramref name="maxAttempts"/>, received within <paramref name="prefetchCount"/>
    /// others, is given up before it runs. A handler that has failed is judged by the whole count
    /// (<see cref="Attempt"/>); here nothing says that the job had any part in it.
    /// </summary>
    public bool ForbidsAnotherRun(int maxAttempts, int prefetchCount)
        => OwnAttempts >= maxAttempts || Deliveries >= Math.Max(maxAttempts, ReturnsThatSpeakForThemselves(prefetchCount));

    /// <summary>
    /// Whether the flow it wakes is given up because of <see cref="EarlierRuns"/>. A copy does not tell how the run ended that it
    /// was made for, whether that failed or its process died for reasons of its own, so the limit is the same as for returns.
    /// </summary>
    public bool HasHadItsRuns(int maxAttempts, int prefetchCount)
        => EarlierRuns >= Math.Max(maxAttempts, ReturnsThatSpeakForThemselves(prefetchCount));

    /// <summary>How often the broker has delivered this copy of it before. A classic queue tells only whether it has.</summary>
    public long Returns => Math.Max(Deliveries, Redelivered ? 1 : 0);

    /// <summary>
    /// The 1-based number of this attempt, by which a handler that has failed is judged. A classic queue marks a
    /// message its consumer never started just like one whose handler died, so behind the dead-letter
    /// exchange, which counts every failure by itself, that mark is not held against the job.
    /// </summary>
    public int Attempt => (int)Math.Min(EarlierDeliveries + Counted + 1, int.MaxValue);

    /// <summary>What the broker counts of the attempts before this one, for this copy alone.</summary>
    private long Counted => Deliveries > 0 ? PriorAttempts : Math.Max(Deaths, Redelivered ? 1 : 0);

    /// <summary>What a further copy has to carry (<see cref="EarlierDeliveriesHeader"/>). Not the deaths: <c>x-death</c> goes along with it.</summary>
    public long DeliveriesForACopy => EarlierDeliveries + Counted - Deaths;

    /// <summary>Reads what the broker says about <paramref name="delivery"/>, which came from <paramref name="queue"/>.</summary>
    public static RabbitMqDeliveryHistory Read(RabbitMqDelivery delivery, string queue)
    {
        var redelivered = delivery.Redelivered;
        if (delivery.BasicProperties.Headers is not { } headers)
            return new RabbitMqDeliveryHistory(0, 0, redelivered);

        // The queue sets its count on a redelivery only. On a first delivery the header is one the publisher
        // copied from a message it had received itself.
        var deliveries = redelivered
            ? Math.Max(ReadCount(headers, DeliveryCountHeader), ReadCount(headers, AcquiredCountHeader))
            : 0;
        return new RabbitMqDeliveryHistory(
            ReadDeaths(headers, queue),
            deliveries,
            redelivered,
            ReadCount(headers, EarlierRunsHeader),
            headers.ContainsKey(EarlierRunsHeader),
            ReadCount(headers, EarlierDeliveriesHeader));
    }

    private static long ReadDeaths(IDictionary<string, object?> headers, string queue)
    {
        if (!headers.TryGetValue("x-death", out var raw) || raw is not IEnumerable entries)
            return 0;

        long deaths = 0;
        foreach (var entry in entries)
        {
            // One entry for each queue and reason the message ever died of, queues of other applications on its
            // way here included (a producer's delay queue, for one). They say nothing about attempts made here.
            if (entry is not IDictionary fields
                || (ReadText(fields["queue"]) is { } name && !StringComparer.Ordinal.Equals(name, queue)))
            {
                continue;
            }

            // Expired, or pushed out by a length limit, while it waited: no consumer was given it.
            if (ReadText(fields["reason"]) is not ("expired" or "maxlen"))
                deaths += ToCount(fields["count"]);
        }

        return deaths;
    }

    private static long ReadCount(IDictionary<string, object?> headers, string name)
        => headers.TryGetValue(name, out var raw) ? ToCount(raw) : 0;

    /// <summary>
    /// A count from a header, which any publisher can write: 0 for what is no number, and never above
    /// <see cref="int.MaxValue"/>, so that adding to it cannot wrap round to an attempt below every cap.
    /// </summary>
    private static long ToCount(object? value)
    {
        try
        {
            return Math.Clamp(Convert.ToInt64(value), 0, int.MaxValue);
        }
        catch (Exception ex) when (ex is FormatException or InvalidCastException or OverflowException)
        {
            return 0;
        }
    }

    /// <summary>The text of a header value or of a field in it: the broker hands strings over as their UTF-8 bytes. <c>null</c> for anything else.</summary>
    internal static string? ReadText(object? value)
        => value switch
        {
            string text => text,
            byte[] bytes => Encoding.UTF8.GetString(bytes),
            ReadOnlyMemory<byte> memory => Encoding.UTF8.GetString(memory.Span),
            _ => null
        };
}
