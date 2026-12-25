using AsyncResponse;
using AsyncResponse.Transports.SqlServer;
using Microsoft.Extensions.DependencyInjection.Extensions;

namespace Microsoft.Extensions.DependencyInjection;

/// <summary>DI registration for the Microsoft SQL Server AsyncResponse transport package.</summary>
public static class SqlServerAsyncResponseTransportServiceCollectionExtensions
{
    /// <summary>
    /// Registers SQL Server as the worker transport and response ingress in one call:
    /// worker jobs are inserted into the configured worker queue, hosted subscribers claim rows with
    /// <c>UPDLOCK, ROWLOCK, READPAST</c> (SQL Server's <c>SKIP LOCKED</c> equivalent), and response
    /// rows are fed into the transport-neutral <see cref="IAsyncResponseIngress"/>. Configure
    /// <see cref="SqlServerAsyncResponseTransportOptions.ConnectionString"/> with the application's
    /// SQL Server database.
    /// </summary>
    public static AsyncResponseRegistrationBuilder WithSqlServerTransport(
        this AsyncResponseRegistrationBuilder builder,
        Action<SqlServerAsyncResponseTransportOptions> configure)
    {
        ArgumentNullException.ThrowIfNull(configure);

        var services = builder.Services;
        services.AddOptions();
        services.Configure(configure);

        services.TryAddSingleton<SqlServerTransportStore>();
        // Factory registration so the transport shares the singleton store: DI would otherwise
        // pick the public one-arg constructor (internal ctors are invisible to it), giving the
        // publisher a private store whose in-process MessagePublished event the subscribers never
        // observe — silently downgrading every same-process publish from instant wake to
        // poll-interval latency.
        services.TryAddSingleton(provider => new SqlServerWorkerTransport(
            provider.GetRequiredService<Microsoft.Extensions.Options.IOptions<SqlServerAsyncResponseTransportOptions>>(),
            provider.GetRequiredService<SqlServerTransportStore>()));
        services.Replace(ServiceDescriptor.Singleton<IWorkerTransport>(provider => provider.GetRequiredService<SqlServerWorkerTransport>()));
        services.Replace(ServiceDescriptor.Singleton<IAsyncResponseReplyTargetProvider, SqlServerReplyTargetProvider>());
        services.AddSingleton(provider =>
        {
            // Resolved ack modes declared to the Core startup validator, which vetoes early ACK on
            // the worker queue durable-flow wake-ups ride (see AsyncResponseStartupValidator).
            var options = provider.GetRequiredService<Microsoft.Extensions.Options.IOptions<SqlServerAsyncResponseTransportOptions>>().Value;
            return new AsyncResponseTransportMarker(SqlServerAsyncResponseTransportOptions.TransportName)
            {
                HostShutdownTimeout = options.HostShutdownTimeout,
                WorkerHandlerStopWait = options.WorkerSubscriber.AckMode == SqlServerAckMode.AckAfterEnqueue
                    ? options.WorkerSubscriber.BackgroundDrainTimeout
                    : null,
                WorkerSubscriberUsesEarlyAck = options.WorkerSubscriber.AckMode == SqlServerAckMode.AckAfterEnqueue,
                WorkerAckModePath = $"{nameof(SqlServerAsyncResponseTransportOptions)}.{nameof(options.WorkerSubscriber)}.{nameof(options.WorkerSubscriber.AckMode)}",
                ResponseSubscriberUsesEarlyAck = options.ResponseSubscriber.AckMode == SqlServerAckMode.AckAfterEnqueue,
                ResponseAckModePath = $"{nameof(SqlServerAsyncResponseTransportOptions)}.{nameof(options.ResponseSubscriber)}.{nameof(options.ResponseSubscriber.AckMode)}",
                UnreadReplyTargets = AsyncResponseTransportMarker.NotRead(
                    options.ReplyTargets,
                    static target => target.ResponseQueue,
                    target => target.ResponseQueue == options.ResponseQueue)
            };
        });

        services.AddHostedService<SqlServerWorkerSubscriber>();
        services.AddHostedService<SqlServerResponseIngressSubscriber>();

        return builder;
    }
}
