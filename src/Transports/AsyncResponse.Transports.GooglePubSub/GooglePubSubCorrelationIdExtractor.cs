using Google.Cloud.PubSub.V1;

namespace AsyncResponse.Transports.GooglePubSub;

/// <summary>
/// Extracts the AsyncResponse correlation id from an inbound response message: first from the
/// configured message attribute, then from the JSON body via the configured paths (walked by the
/// shared <see cref="CorrelationIdJsonPaths"/>).
/// </summary>
internal static class GooglePubSubCorrelationIdExtractor
{
    /// <summary>Extracts the correlation id from the supplied message.</summary>
    public static string? Extract(
        PubsubMessage message,
        string messageJson,
        GooglePubSubAsyncResponseOptions options)
    {
        if (ReadAttribute(message, options) is { } attributeValue && !string.IsNullOrWhiteSpace(attributeValue))
            return attributeValue;

        return CorrelationIdJsonPaths.Extract(messageJson, options.CorrelationIdJsonPaths);
    }

    /// <summary>
    /// The correlation id in the message's attributes, if there is one. An attribute whose name is written in another case
    /// counts only where the exact one is missing: Pub/Sub takes the two for different ones.
    /// </summary>
    public static string? ReadAttribute(PubsubMessage message, GooglePubSubAsyncResponseOptions options)
    {
        if (string.IsNullOrWhiteSpace(options.CorrelationIdAttribute))
            return null;

        if (message.Attributes.TryGetValue(options.CorrelationIdAttribute, out var value))
            return value;

        foreach (var attribute in message.Attributes)
        {
            if (StringComparer.OrdinalIgnoreCase.Equals(attribute.Key, options.CorrelationIdAttribute))
                return attribute.Value;
        }

        return null;
    }
}
