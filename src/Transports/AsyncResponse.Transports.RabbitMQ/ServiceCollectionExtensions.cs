using AsyncResponse;
using AsyncResponse.Transports.RabbitMQ;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Logging;

namespace Microsoft.Extensions.DependencyInjection;

/// <summary>
/// DI registration for the RabbitMQ AsyncResponse transport.
/// </summary>
public static class RabbitMqAsyncResponseServiceCollectionExtensions
{
    /// <summary>
    /// Registers RabbitMQ as the worker transport and response ingress in one call:
    /// <list type="bullet">
    /// <item><description>worker jobs are published to <see cref="RabbitMqAsyncResponseOptions.WorkerExchange"/> with <see cref="RabbitMqAsyncResponseOptions.WorkerRoutingKey"/>;</description></item>
    /// <item><description>a hosted consumer reads <see cref="RabbitMqAsyncResponseOptions.WorkerQueue"/> and executes worker jobs;</description></item>
    /// <item><description>a hosted consumer reads <see cref="RabbitMqAsyncResponseOptions.ResponseQueue"/> and feeds responses into <see cref="IAsyncResponseIngress"/>.</description></item>
    /// </list>
    /// RabbitMQ is a transport, not a recovery store: pair it with a channel
    /// (<c>.WithInMemoryChannel()</c> for simple apps, or <c>.WithRedisChannel()</c> when late
    /// responses must survive redeploys), which provides the waiter side and recovery state.
    /// </summary>
    public static AsyncResponseRegistrationBuilder WithRabbitMqTransport(
        this AsyncResponseRegistrationBuilder builder,
        Action<RabbitMqAsyncResponseOptions> configure)
    {
        ArgumentNullException.ThrowIfNull(configure);

        var services = builder.Services;
        services.AddOptions();
        services.Configure(configure);

        services.TryAddSingleton(provider => new RabbitMqWorkerTransport(
            provider.GetRequiredService<Microsoft.Extensions.Options.IOptions<RabbitMqAsyncResponseOptions>>(),
            provider.GetService<ILogger<RabbitMqWorkerTransport>>()));
        services.Replace(ServiceDescriptor.Singleton<IWorkerTransport>(provider =>
            provider.GetRequiredService<RabbitMqWorkerTransport>()));
        services.Replace(ServiceDescriptor.Singleton<IAsyncResponseReplyTargetProvider, RabbitMqReplyTargetProvider>());
        services.AddSingleton(provider =>
        {
            // Resolved ack modes declared to the Core startup validator, which vetoes early ACK on
            // the worker queue durable-flow wake-ups ride (see AsyncResponseStartupValidator).
            var options = provider.GetRequiredService<Microsoft.Extensions.Options.IOptions<RabbitMqAsyncResponseOptions>>().Value;
            return new AsyncResponseTransportMarker("RabbitMQ")
            {
                HostShutdownTimeout = options.HostShutdownTimeout,
                WorkerHandlerStopWait = options.WorkerSubscriber.AckMode == RabbitMqAckMode.AckAfterEnqueue
                    ? options.WorkerSubscriber.BackgroundDrainTimeout
                    : AwaitingRabbitMqMessageDispatcher.ResolveInFlightDrainTimeout(options, options.WorkerSubscriber, RabbitMqSubscriberRole.Worker),
                WorkerSubscriberUsesEarlyAck = options.WorkerSubscriber.AckMode == RabbitMqAckMode.AckAfterEnqueue,
                WorkerAckModePath = $"{nameof(RabbitMqAsyncResponseOptions)}.{nameof(options.WorkerSubscriber)}.{nameof(options.WorkerSubscriber.AckMode)}",
                ResponseSubscriberUsesEarlyAck = options.ResponseSubscriber.AckMode == RabbitMqAckMode.AckAfterEnqueue,
                ResponseAckModePath = $"{nameof(RabbitMqAsyncResponseOptions)}.{nameof(options.ResponseSubscriber)}.{nameof(options.ResponseSubscriber.AckMode)}",
                UnreadReplyTargets = AsyncResponseTransportMarker.NotRead(
                    options.ReplyTargets,
                    static target => string.IsNullOrWhiteSpace(target.Exchange) || string.IsNullOrWhiteSpace(target.RoutingKey) ? null : $"{target.Exchange}:{target.RoutingKey}",
                    target => target.Queue == options.ResponseQueue
                        || (target.Exchange == options.ResponseExchange && target.RoutingKey == options.ResponseRoutingKey)),
                ReadsReplyTargetIf = $"its routing key is bound to the queue {options.ResponseQueue}"
            };
        });

        services.AddHostedService<RabbitMqWorkerSubscriber>();
        services.AddHostedService<RabbitMqResponseIngressSubscriber>();

        return builder;
    }
}
