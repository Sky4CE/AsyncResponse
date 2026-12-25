using AsyncResponse;
using AsyncResponse.Channels.SqlServer;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Options;

namespace Microsoft.Extensions.DependencyInjection;

/// <summary>DI registration for the Microsoft SQL Server-backed AsyncResponse channel package.</summary>
public static class SqlServerAsyncResponseChannelServiceCollectionExtensions
{
    /// <summary>
    /// Registers SQL Server as the response channel — behind
    /// <see cref="IAsyncResponsePublisher"/>, <see cref="IAsyncResponseSubscriber"/>, and
    /// <see cref="IRecoverableAsyncResponseSubscriber"/> — together with the durable SQL Server
    /// recovery-state store. Active waiters are woken by an adaptive polling sweep (tight while
    /// waiters are subscribed, backed off while idle) because SQL Server has no
    /// <c>LISTEN/NOTIFY</c>; same-process deliveries bypass the sweep entirely. Configure
    /// <see cref="SqlServerAsyncResponseChannelOptions.ConnectionString"/> with the application's
    /// SQL Server database.
    /// </summary>
    public static AsyncResponseRegistrationBuilder WithSqlServerChannel(
        this AsyncResponseRegistrationBuilder builder,
        Action<SqlServerAsyncResponseChannelOptions>? configure = null)
    {
        var services = builder.Services;
        services.AddOptions();
        if (configure is not null)
            services.Configure(configure);

        services.TryAddSingleton<SqlServerChannelSql>();

        services.TryAddSingleton<SqlServerRecoveryStateStore>();
        services.Replace(ServiceDescriptor.Singleton<IRecoveryStateStore>(provider => provider.GetRequiredService<SqlServerRecoveryStateStore>()));
        // The watchdog scans the store that the channel writes to, which an application may replace (see WithInMemoryChannel).
        services.Replace(ServiceDescriptor.Singleton<IRecoveryStateScanner>(provider =>
            provider.GetRequiredService<IRecoveryStateStore>() as IRecoveryStateScanner ?? AsyncResponseWatchdog.NonScanningRecoveryStateScanner.Instance));

        services.TryAddSingleton<SqlServerAsyncResponseChannel>();
        services.Replace(ServiceDescriptor.Singleton<IAsyncResponsePublisher>(provider => provider.GetRequiredService<SqlServerAsyncResponseChannel>()));
        services.Replace(ServiceDescriptor.Singleton<IRawAsyncResponsePublisher>(provider => provider.GetRequiredService<SqlServerAsyncResponseChannel>()));
        services.Replace(ServiceDescriptor.Singleton<IAsyncResponseSubscriber>(provider => provider.GetRequiredService<SqlServerAsyncResponseChannel>()));
        services.Replace(ServiceDescriptor.Singleton<IRecoverableAsyncResponseSubscriber>(provider => provider.GetRequiredService<SqlServerAsyncResponseChannel>()));
        services.Replace(ServiceDescriptor.Singleton<IActiveSubscriberProbe>(provider => provider.GetRequiredService<SqlServerAsyncResponseChannel>()));

        services.Replace(ServiceDescriptor.Singleton<IRecoverableAsyncResponseBuilder>(provider => new RecoverableAsyncResponseBuilder(
            provider.GetRequiredService<IRecoverableAsyncResponseSubscriber>(),
            provider.GetService<IWorkerTransport>(),
            provider.GetService<IAsyncResponseReplyTargetProvider>(),
            provider.GetRequiredService<AsyncResponseContextPropagation>(),
            provider.GetService<TimeProvider>(),
            // The producer-side mirror of the ingress's inbound size budget (WorkerJobTooLargeException).
            provider.GetService<IOptions<AsyncResponseOptions>>())));
        services.Replace(ServiceDescriptor.Singleton<IAsyncResponseBuilder>(provider => provider.GetRequiredService<IRecoverableAsyncResponseBuilder>()));

        // The resolved default waiter timeout is declared through the marker so the startup
        // validator can warn about a durable-flow ledger TTL that a timeout-less wait can
        // out-live, and the flow engine can extend a parked ledger by it — without either
        // referencing channel option types.
        services.AddSingleton(provider =>
        {
            var options = provider.GetRequiredService<Microsoft.Extensions.Options.IOptions<SqlServerAsyncResponseChannelOptions>>().Value;
            return new AsyncResponseChannelMarker(SqlServerAsyncResponseChannelOptions.ChannelName)
            {
                EffectiveDefaultWaitTimeout = options.DefaultTimeout ?? options.RecoveryStateExpiry
            };
        });
        return builder;
    }
}
