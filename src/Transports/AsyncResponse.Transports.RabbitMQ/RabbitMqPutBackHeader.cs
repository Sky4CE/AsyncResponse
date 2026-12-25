using System.Globalization;

namespace AsyncResponse.Transports.RabbitMQ;

/// <summary>
/// The header of a response that has gone to the end of its queue as a copy, because this build cannot read it and somebody
/// waits for it (<see cref="UnreadableResponse"/>). <c>basic.nack</c> would put it in front of all others again. Anybody who may
/// publish a response can write such a header too, so nothing in it may keep a response from being given up.
/// </summary>
/// <param name="RefusedSince">When a replica could not read it for the first time.</param>
/// <param name="PutBackAt">When this copy was written. It does not go round again right after that.</param>
internal readonly record struct RabbitMqPutBackHeader(DateTimeOffset RefusedSince, DateTimeOffset PutBackAt)
{
    internal const string Key = "AR-Put-Back";

    public string Value => string.Create(CultureInfo.InvariantCulture, $"{RefusedSince:O};{PutBackAt:O}");

    /// <summary><c>null</c> for a response that has not gone round yet, and for a header that makes no sense.</summary>
    public static RabbitMqPutBackHeader? Read(RabbitMqDelivery delivery)
        => delivery.BasicProperties.Headers is { } headers
            && headers.TryGetValue(Key, out var raw)
            && RabbitMqDeliveryHistory.ReadText(raw)?.Split(';') is [var refusedSince, var putBackAt]
            && DateTimeOffset.TryParseExact(refusedSince, "O", CultureInfo.InvariantCulture, DateTimeStyles.None, out var since)
            && DateTimeOffset.TryParseExact(putBackAt, "O", CultureInfo.InvariantCulture, DateTimeStyles.None, out var at)
                ? new RabbitMqPutBackHeader(since, at)
                : null;
}
