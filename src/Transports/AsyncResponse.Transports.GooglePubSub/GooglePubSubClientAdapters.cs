using Google.Cloud.PubSub.V1;

namespace AsyncResponse.Transports.GooglePubSub;

internal interface IGooglePubSubPublisherClient
{
    Task<string> PublishAsync(PubsubMessage message, CancellationToken cancellationToken);
    Task ShutdownAsync(TimeSpan timeout);
}

internal sealed class GooglePubSubPublisherClientAdapter(PublisherClient inner) : IGooglePubSubPublisherClient
{
    /// <summary>
    /// Hands the message to the client library. The task ends when the library is done with it, not when a
    /// caller stops waiting: the library cannot take a message back, and sends it once it gets that far. So
    /// the token counts only until then, and how long to wait is the caller's own business.
    /// </summary>
    public Task<string> PublishAsync(PubsubMessage message, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        return inner.PublishAsync(message);
    }

    /// <summary>Runs the ShutdownAsync operation.</summary>
    public Task ShutdownAsync(TimeSpan timeout)
        => inner.ShutdownAsync(timeout);
}

internal interface IGooglePubSubSubscriberClient
{
    Task StartAsync(Func<PubsubMessage, CancellationToken, Task<SubscriberClient.Reply>> handler);
    Task StopAsync(SubscriberClient.ShutdownOptions options, CancellationToken cancellationToken);
}

internal sealed class GooglePubSubSubscriberClientAdapter(SubscriberClient inner) : IGooglePubSubSubscriberClient
{
    /// <summary>Starts this service.</summary>
    public Task StartAsync(Func<PubsubMessage, CancellationToken, Task<SubscriberClient.Reply>> handler)
        => inner.StartAsync(handler);

    /// <summary>Stops this service.</summary>
    public Task StopAsync(SubscriberClient.ShutdownOptions options, CancellationToken cancellationToken)
        => inner.StopAsync(options, cancellationToken);
}
