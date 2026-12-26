using Azure.Messaging.ServiceBus;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;

namespace AsyncResponse.Transports.AzureServiceBus;

internal interface IAzureServiceBusClient : IAsyncDisposable
{
    IAzureServiceBusSender CreateSender(string queue);
    IAzureServiceBusReceiver CreateReceiver(string queue, AzureServiceBusSubscriberOptions subscriberOptions);
}

internal sealed class AzureServiceBusClientAdapter(
    ServiceBusClient inner,
    bool ownsClient) : IAzureServiceBusClient
{
    /// <summary>
    /// How long one send may take: about one try of the SDK. At its defaults it makes four of 60 s each
    /// before it gives up, and a flow start repeats a failed publish as well.
    /// </summary>
    private static readonly TimeSpan SendLimit = TimeSpan.FromMinutes(1);

    /// <summary>Clocks the limit of a send and what a receiver waits for; replaced by tests to drive them virtually.</summary>
    internal TimeProvider Clock { get; init; } = TimeProvider.System;

    /// <summary>For the receivers it creates: a message they give up is reported here.</summary>
    internal ILogger Logger { get; init; } = NullLogger.Instance;

    /// <summary>The queue that carries responses. For the receivers it creates: their instruments tell the two roles apart.</summary>
    internal string? ResponseQueue { get; init; }

    /// <summary>
    /// Creates a sender for the requested queue. The limit is for the client the library created: an
    /// application that registers its own has chosen that client's retry options.
    /// </summary>
    public IAzureServiceBusSender CreateSender(string queue)
        => new AzureServiceBusSenderAdapter(inner.CreateSender(queue), ownsClient ? SendLimit : Timeout.InfiniteTimeSpan, Clock);

    /// <summary>Creates a peek-lock receiver for the requested queue.</summary>
    public IAzureServiceBusReceiver CreateReceiver(
        string queue,
        AzureServiceBusSubscriberOptions subscriberOptions)
        => new AzureServiceBusReceiverAdapter(inner.CreateReceiver(
            queue,
            new ServiceBusReceiverOptions
            {
                ReceiveMode = ServiceBusReceiveMode.PeekLock,
                PrefetchCount = subscriberOptions.PrefetchCount
            }))
        {
            Clock = Clock,
            Logger = Logger,
            Prefetches = subscriberOptions.PrefetchCount > 0,

            // Service Bus takes "Jobs" and "jobs" for one queue.
            Role = StringComparer.OrdinalIgnoreCase.Equals(queue, ResponseQueue) ? "response" : "worker"
        };

    /// <summary>Releases resources held by this instance.</summary>
    public async ValueTask DisposeAsync()
    {
        if (ownsClient)
            await inner.DisposeAsync().ConfigureAwait(false);
    }
}

internal static class AzureServiceBusClientResolver
{
    public static IAzureServiceBusClient Create(IServiceProvider provider)
    {
        var logger = provider.GetService<ILoggerFactory>()?.CreateLogger<AzureServiceBusReceiverAdapter>() ?? (ILogger)NullLogger.Instance;
        var options = provider.GetRequiredService<Microsoft.Extensions.Options.IOptions<AzureServiceBusAsyncResponseOptions>>().Value;
        if (provider.GetService<ServiceBusClient>() is { } registeredClient)
            return new AzureServiceBusClientAdapter(registeredClient, ownsClient: false) { Logger = logger, ResponseQueue = options.ResponseQueue };

        var connectionString = AzureServiceBusOptionsValidator.Required(options.ConnectionString, nameof(options.ConnectionString));
        return new AzureServiceBusClientAdapter(new ServiceBusClient(connectionString), ownsClient: true) { Logger = logger, ResponseQueue = options.ResponseQueue };
    }
}

internal interface IAzureServiceBusSender : IAsyncDisposable
{
    Task SendMessageAsync(AzureServiceBusOutboundMessage message, CancellationToken cancellationToken = default);
    Task CloseAsync(CancellationToken cancellationToken = default);
}

internal sealed class AzureServiceBusSenderAdapter(ServiceBusSender inner, TimeSpan sendLimit, TimeProvider clock) : IAzureServiceBusSender
{
    /// <summary>
    /// Sends the supplied outbound message. A send that gets no answer within the limit ends in a
    /// <see cref="TimeoutException"/>, and is left running.
    /// </summary>
    public async Task SendMessageAsync(AzureServiceBusOutboundMessage message, CancellationToken cancellationToken = default)
    {
        var serviceBusMessage = new ServiceBusMessage(BinaryData.FromString(message.Body))
        {
            ContentType = "application/json",
            MessageId = message.MessageId,
            CorrelationId = message.CorrelationId
        };

        // Native delayed delivery: the broker holds a scheduled message and enqueues it at the
        // requested instant — the message survives restarts on the broker, unlike any client-side
        // timer.
        if (message.ScheduledEnqueueTime is { } scheduledEnqueueTime)
            serviceBusMessage.ScheduledEnqueueTime = scheduledEnqueueTime;

        foreach (var property in message.ApplicationProperties)
            serviceBusMessage.ApplicationProperties[property.Key] = property.Value;

        if (sendLimit == Timeout.InfiniteTimeSpan)
        {
            await inner.SendMessageAsync(serviceBusMessage, cancellationToken).ConfigureAwait(false);
            return;
        }

        try
        {
            await BoundedCall.RunAsync(
                token => inner.SendMessageAsync(serviceBusMessage, token),
                sendLimit,
                "The send",
                cancellationToken,
                clock).ConfigureAwait(false);
        }
        catch (TimeoutException ex)
        {
            throw new TimeoutException(
                $"Azure Service Bus did not confirm the send to queue '{inner.EntityPath}' within {sendLimit}. The message may have been accepted all the same.",
                ex);
        }
    }

    /// <summary>Closes the sender link.</summary>
    public Task CloseAsync(CancellationToken cancellationToken = default)
        => inner.CloseAsync(cancellationToken);

    /// <summary>Releases resources held by this instance.</summary>
    public ValueTask DisposeAsync() => inner.DisposeAsync();
}

internal interface IAzureServiceBusReceiver : IAsyncDisposable
{
    Task<IReadOnlyList<AzureServiceBusTransportDelivery>> ReceiveMessagesAsync(
        int maxMessages,
        TimeSpan maxWaitTime,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Ends once nothing that was given back can come to this receiver any more, or when <paramref name="limit"/> is over. To be
    /// awaited before <see cref="CloseAsync"/>.
    /// </summary>
    Task WaitForReturnsAsync(TimeSpan limit) => Task.CompletedTask;

    Task CloseAsync(CancellationToken cancellationToken = default);
}

internal sealed class AzureServiceBusReceiverAdapter(
    ServiceBusReceiver inner,
    string? queueOverride = null) : IAzureServiceBusReceiver
{
    /// <summary>
    /// How long a receiver stays open, at least, after it has given a message back. A receive that got less than it asked for leaves
    /// the rest of its request behind at the namespace, and with that the message comes straight back to this receiver, once for each
    /// message not received. The client library releases what nobody waits for, but a close that comes in between overtakes it, or
    /// the namespace does not answer it for half a minute, and the message stays locked for nobody until its lock lapses. (With a
    /// prefetch window the library keeps what comes, and releases it as it closes.)
    /// <para>
    /// This much is for a slow host. For each message not received comes the time in which it can come and go once: the network's share
    /// is in what it took to give the message back, and <see cref="NamespaceTime"/> is the namespace's.
    /// </para>
    /// </summary>
    internal static readonly TimeSpan ReturnTime = TimeSpan.FromMilliseconds(250);

    /// <summary>How long the namespace may take to make a released message available again. The emulator takes 10 to 20 ms.</summary>
    internal static readonly TimeSpan NamespaceTime = TimeSpan.FromMilliseconds(25);

    /// <summary>The most that all of it may take: a message left locked is late, not lost.</summary>
    internal static readonly TimeSpan LongestReturnTime = TimeSpan.FromSeconds(2);

    /// <summary>Set while a close runs, and left set when it failed or never came back: see <see cref="DisposeAsync"/>.</summary>
    private volatile bool _closeUnfinished;

    /// <summary>
    /// How many messages the namespace may still send without being asked again: what the receives have asked for and not got. It
    /// keeps the rest of an earlier request, also when a later and smaller one is met.
    /// </summary>
    private volatile int _openRequest;

    /// <summary>When a message was given back last, by <see cref="Clock"/>; 0 when none was.</summary>
    private long _gaveBackAt;

    /// <summary>How long that took, in ticks.</summary>
    private long _givingBackTook;

    /// <summary>Whether the client library has a prefetch window.</summary>
    internal bool Prefetches { get; init; }

    /// <summary>Clocks <see cref="ReturnTime"/>.</summary>
    internal TimeProvider Clock { get; init; } = TimeProvider.System;

    internal ILogger Logger { get; init; } = NullLogger.Instance;

    /// <summary><c>worker</c> or <c>response</c>, for the instruments.</summary>
    internal string Role { get; init; } = "worker";

    /// <summary>Receives and wraps messages from Service Bus.</summary>
    public async Task<IReadOnlyList<AzureServiceBusTransportDelivery>> ReceiveMessagesAsync(
        int maxMessages,
        TimeSpan maxWaitTime,
        CancellationToken cancellationToken = default)
    {
        _openRequest = Math.Max(_openRequest, maxMessages);
        var messages = await inner.ReceiveMessagesAsync(maxMessages, maxWaitTime, cancellationToken).ConfigureAwait(false);
        _openRequest = Math.Max(_openRequest - messages.Count, 0);
        if (messages.Count == 0)
            return [];

        var queue = queueOverride ?? inner.EntityPath;
        var deliveries = new List<AzureServiceBusTransportDelivery>(messages.Count);
        for (var i = 0; i < messages.Count; i++)
        {
            var message = messages[i];
            try
            {
                deliveries.Add(CreateDelivery(queue, message));
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                // One message must not fail the whole receive: nothing of the batch would be settled then, and
                // its other messages would lose a delivery attempt with it. The Body getter throws for an AMQP
                // Value or Sequence body, which a JMS or raw AMQP producer sends. Bury this one and keep the rest.
                await DeadLetterUnprojectableAsync(message, queue, ex, cancellationToken).ConfigureAwait(false);
            }
        }

        return deliveries;
    }

    /// <summary>
    /// Buries a message this adapter cannot project (an unsupported AMQP body type), and says so: its sender
    /// waits for an answer that never comes, and nothing else names the cause. Best-effort: when the
    /// dead-letter itself fails, the lock lapses and the broker redelivers. A stop leaves the call running
    /// instead of waiting for it.
    /// </summary>
    private async Task DeadLetterUnprojectableAsync(ServiceBusReceivedMessage message, string queue, Exception cause, CancellationToken stopping)
    {
        Exception? failure = null;
        try
        {
            await BoundedCall.RunAsync(
                _ => inner.DeadLetterMessageAsync(
                    message,
                    deadLetterReason: "AsyncResponseUnsupportedBody",
                    deadLetterErrorDescription: cause.GetType().Name,
                    cancellationToken: CancellationToken.None),
                Timeout.InfiniteTimeSpan,
                "Dead-lettering the message",
                stopping).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            // Not rethrown: the caller is mid-batch and would lose the deliveries already projected.
            failure = ex;
        }

        if (failure is null)
            AsyncResponseDiagnostics.RecordDeadLettered("azure_service_bus", Role);
        SafeLog.Try(
            (Logger, failure, MessageId: AzureServiceBusTransportDelivery.IdForLog(message.MessageId), queue, Cause: cause.GetType().Name),
            static state =>
            {
                if (state.failure is null)
                {
                    state.Logger.LogWarning(
                        "Azure Service Bus message {MessageId} on {Queue} has a body that cannot be read ({Cause}) and was moved to the dead-letter queue. The transport reads Data bodies; JMS and raw AMQP clients may send a Value or Sequence body.",
                        state.MessageId,
                        state.queue,
                        state.Cause);
                }
                else
                {
                    state.Logger.LogWarning(
                        state.failure,
                        "Azure Service Bus message {MessageId} on {Queue} has a body that cannot be read ({Cause}) and could not be moved to the dead-letter queue, or not before the subscriber stopped. If it is still in the queue, it is delivered again when its lock lapses.",
                        state.MessageId,
                        state.queue,
                        state.Cause);
                }
            });
    }

    private AzureServiceBusTransportDelivery CreateDelivery(
        string queue,
        ServiceBusReceivedMessage message)
        => new(
            queue,
            message.Body.ToString(),
            message.MessageId,
            message.CorrelationId,
            message.SequenceNumber,
            message.DeliveryCount,
            CopyApplicationProperties(message.ApplicationProperties),
            () => new ValueTask(inner.CompleteMessageAsync(message, CancellationToken.None)),
            () => new ValueTask(GiveBackAsync(message)),
            (reason, description) => new ValueTask(inner.DeadLetterMessageAsync(
                message,
                deadLetterReason: reason,
                deadLetterErrorDescription: description,
                cancellationToken: CancellationToken.None)),
            // Settlement deliberately ignores cancellation so an in-flight message still settles
            // during shutdown; how long that is waited for is the subscriber's business. Lock renewal
            // is a background courtesy and takes the caller's token, but the SDK looks at it only
            // between its own tries: a renew that gets no answer runs on for up to 60 s.
            cancellationToken => new ValueTask(inner.RenewMessageLockAsync(message, cancellationToken)),
            // Read on demand: every renewal moves it.
            () => message.LockedUntil)
        {
            TimeToLive = HasEnd(message) ? message.TimeToLive : null,
            ExpiresAt = HasEnd(message) ? message.ExpiresAt : null
        };

    private async Task GiveBackAsync(ServiceBusReceivedMessage message)
    {
        var began = Clock.GetTimestamp();
        try
        {
            await inner.AbandonMessageAsync(message, cancellationToken: CancellationToken.None).ConfigureAwait(false);
        }
        finally
        {
            // Also after a failure: without an answer nobody knows whether the namespace has it back.
            Volatile.Write(ref _givingBackTook, Clock.GetElapsedTime(began).Ticks);
            Volatile.Write(ref _gaveBackAt, Clock.GetTimestamp());
        }
    }

    /// <summary>
    /// Whether the message's time to live is ever over. The client library says "never" with the last instant there is.
    /// </summary>
    private static bool HasEnd(ServiceBusReceivedMessage message)
        => message.TimeToLive > TimeSpan.Zero && message.EnqueuedTime > DateTimeOffset.MinValue && message.ExpiresAt < DateTimeOffset.MaxValue;

    // Indexer, not the copying constructor: AMQP application-property names are case-sensitive,
    // so a message legally carries keys differing only in case — the constructor's internal Add
    // would throw ArgumentException out of the receive path before any delivery in the batch is
    // settled, stalling the whole batch. Last-seen wins under the case-insensitive comparer the
    // lookups rely on (same shape as the SQS and Kafka adapters).
    private static Dictionary<string, object?> CopyApplicationProperties(IReadOnlyDictionary<string, object> applicationProperties)
    {
        var properties = new Dictionary<string, object?>(applicationProperties.Count, StringComparer.OrdinalIgnoreCase);
        foreach (var property in applicationProperties)
            properties[property.Key] = property.Value;
        return properties;
    }

    /// <inheritdoc cref="IAzureServiceBusReceiver.WaitForReturnsAsync" />
    public Task WaitForReturnsAsync(TimeSpan limit)
    {
        var (open, gaveBackAt) = (_openRequest, Volatile.Read(ref _gaveBackAt));
        if (Prefetches || open == 0 || gaveBackAt == 0)
            return Task.CompletedTask;

        var all = ReturnTime + (open * (NamespaceTime + TimeSpan.FromTicks(Volatile.Read(ref _givingBackTook))));
        var left = (all < LongestReturnTime ? all : LongestReturnTime) - Clock.GetElapsedTime(gaveBackAt);
        var wait = left < limit ? left : limit;
        return wait > TimeSpan.Zero ? Task.Delay(wait, Clock) : Task.CompletedTask;
    }

    /// <summary>Closes the receiver link.</summary>
    public async Task CloseAsync(CancellationToken cancellationToken = default)
    {
        _closeUnfinished = true;
        await inner.CloseAsync(cancellationToken).ConfigureAwait(false);
        _closeUnfinished = false;
    }

    /// <summary>
    /// Releases resources held by this instance. The SDK's dispose is a close with no token, and a
    /// close that failed — its token fired while the link was still draining — marks the SDK's
    /// receiver open again: awaited, the dispose would then wait for that same drain a second time,
    /// for the SDK's whole operation timeout (60 s by default). After a <see cref="CloseAsync"/> that
    /// was given up it is therefore only started: the namespace still takes the link's credit back,
    /// so no message is locked for a receiver nobody reads, and the link is detached if it answers.
    /// </summary>
    public ValueTask DisposeAsync()
    {
        if (!_closeUnfinished)
            return inner.DisposeAsync();

        _ = DisposeInBackgroundAsync();
        return ValueTask.CompletedTask;
    }

    private async Task DisposeInBackgroundAsync()
    {
        try
        {
            await inner.DisposeAsync().ConfigureAwait(false);
        }
        catch
        {
            // The close that was given up has been reported; the link goes with its connection.
        }
    }
}

internal sealed record AzureServiceBusOutboundMessage(
    string Body,
    string MessageId,
    string? CorrelationId,
    IReadOnlyDictionary<string, object?> ApplicationProperties,
    DateTimeOffset? ScheduledEnqueueTime = null);

internal sealed record AzureServiceBusTransportDelivery(
    string Queue,
    string Body,
    string MessageId,
    string? CorrelationId,
    long SequenceNumber,
    int DeliveryCount,
    IReadOnlyDictionary<string, object?> ApplicationProperties,
    Func<ValueTask> CompleteAsync,
    Func<ValueTask> AbandonAsync,
    Func<string, string?, ValueTask> DeadLetterAsync,
    Func<CancellationToken, ValueTask> RenewLockAsync,
    Func<DateTimeOffset>? LockedUntil = null)
{
    /// <summary>
    /// The correlation id of a response, once the subscriber has read it to keep the response in its order:
    /// the body it may come from is not parsed a second time.
    /// </summary>
    public string? ResponseId { get; init; }

    /// <summary>
    /// When the message's time to live is over, by the namespace's clock; <c>null</c> for a message without such an end. A
    /// message that is locked by then stays, and is gone as soon as it is given back.
    /// </summary>
    public DateTimeOffset? ExpiresAt { get; init; }

    /// <summary>For how long the message lives from its enqueueing on; <c>null</c> along with <see cref="ExpiresAt"/>.</summary>
    public TimeSpan? TimeToLive { get; init; }

    /// <summary><see cref="MessageId"/> for a log line.</summary>
    public string LogId => IdForLog(MessageId);

    /// <summary>
    /// A message id for a log line. Whoever may send to the queue chooses it, up to the 128 characters that
    /// Service Bus allows and line breaks included, and a raw AMQP client may leave it out.
    /// </summary>
    public static string IdForLog(string? messageId)
        => string.IsNullOrEmpty(messageId) ? "(none)" : DiagnosticText.EscapedExcerpt(messageId, maxLength: 128);

    /// <summary>What is left of the lock by this host's clock; <c>null</c> when Service Bus did not say.</summary>
    public TimeSpan? LockLeft(TimeProvider clock)
        => LockedUntil?.Invoke() is { } end && end != default ? end - clock.GetUtcNow() : null;
}
