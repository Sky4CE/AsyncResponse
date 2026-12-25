using AsyncResponse.DurableFlows.PostgreSQL;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using NATS.Client.Core;
using Npgsql;

namespace AsyncResponse.IntegrationTests.CrashWorker;

/// <summary>
/// Entry point of the crash-suite subprocess. An explicit class rather than top-level statements:
/// the integration tests reference this assembly for <see cref="CrashWorkerContract"/> and already
/// use the sample app's global <c>Program</c> type, which a second one would make ambiguous.
/// </summary>
internal static class CrashWorkerProgram
{
    private static async Task<int> Main(string[] args)
    {
        var settings = CrashWorkerSettings.FromEnvironment();
        using var host = BuildHost(args, settings);

        await host.Services.GetRequiredService<CrashSuiteJournal>().EnsureCreatedAsync(CancellationToken.None);

        switch (settings.Role)
        {
            case CrashWorkerContract.Roles.Start:
            {
                // The host is built but never started: no subscriber runs here, so the start job
                // can only be picked up by a worker process — the one the scenario is about to kill.
                // Only what creates the queues of SQS has to run, or there is nothing to publish to.
                foreach (var provisioning in host.Services.GetServices<IHostedService>().Where(service => service.GetType().Name.EndsWith("ProvisioningService", StringComparison.Ordinal)))
                    await provisioning.StartAsync(CancellationToken.None);

                var flows = host.Services.GetRequiredService<IDurableFlows>();
                var flowId = settings.WaitsFor is { } wait
                    ? await flows.StartAsync<CrashSuiteWaitingFlow, CrashSuiteWaitInput>(new CrashSuiteWaitInput(wait), settings.FlowId)
                    : await flows.StartAsync<CrashSuiteFlow, CrashSuiteInput>(
                        new CrashSuiteInput(Environment.GetEnvironmentVariable(CrashWorkerContract.Env.Scenario) ?? "unnamed"),
                        settings.FlowId);
                Console.Out.WriteLine($"{CrashWorkerContract.StartedMarker} {flowId}");
                return 0;
            }

            case CrashWorkerContract.Roles.Worker:
            {
                await host.StartAsync();
                Console.Out.WriteLine(
                    $"{CrashWorkerContract.ReadyMarker} worker={settings.WorkerLabel} transport={settings.Transport} crashPoint={settings.CrashPoint} " +
                    $"lease={settings.LeaseDuration} renew={settings.LeaseRenewInterval} lockTimeout={settings.LockTimeout}");

                using var lifetime = new CancellationTokenSource(settings.MaxLifetime);
                await host.WaitForShutdownAsync(lifetime.Token);
                return 0;
            }

            default:
                throw new InvalidOperationException($"{CrashWorkerContract.Env.Role} has unknown value '{settings.Role}'.");
        }
    }

    private static IHost BuildHost(string[] args, CrashWorkerSettings settings)
    {
        // Empty on purpose: everything here comes from CrashWorkerSettings and nothing else. The
        // suite launches this assembly from its own build output, but the default builder would
        // load any appsettings.json in its content root (the working directory) — the copy of this
        // assembly beside the integration tests, for one, shares a folder with the sample app's —
        // and let it reconfigure this process.
        var builder = Host.CreateEmptyApplicationBuilder(new HostApplicationBuilderSettings { Args = args });

        // stdout is the suite's diagnostic transcript. Debug for the engine: the line that matters
        // most when a takeover goes wrong ("skipping duplicate delivery") is logged at Debug.
        builder.Logging.AddSimpleConsole(console =>
        {
            console.SingleLine = true;
            console.TimestampFormat = "HH:mm:ss.fff ";
        });
        builder.Logging.SetMinimumLevel(LogLevel.Information);
        builder.Logging.AddFilter("AsyncResponse", LogLevel.Debug);

        builder.Services.AddSingleton(settings);
        builder.Services.AddSingleton(_ => NpgsqlDataSource.Create(settings.ConnectionString));
        builder.Services.AddSingleton<CrashSuiteJournal>();
        builder.Services.AddSingleton<ICrashSuiteJobs, CrashSuiteJobs>();
        builder.Services.AddSingleton<WaitCrash>();
        builder.Services.AddSingleton<IDurableFlowExecutionObserver, CrashPointObserver>();
        if (settings.ClockAhead > TimeSpan.Zero)
            builder.Services.AddSingleton<TimeProvider>(new ClockAhead(settings.ClockAhead));

        var asyncResponse = builder.Services.AddAsyncResponse();

        // Only a flow that waits for an answer uses the channel, and its processes and the suite have to share it.
        // One must be registered in any case.
        if (settings.WaitsFor == CrashWorkerContract.Waits.Answer)
            asyncResponse.WithPostgreSqlChannel(options => options.SchemaName = settings.Schema);
        else
            asyncResponse.WithInMemoryChannel();

        AddTransport(builder.Services, asyncResponse, settings);

        asyncResponse.WithPostgreSqlDurableFlows(options =>
        {
            options.SchemaName = settings.Schema;
            options.TableName = CrashWorkerContract.Tables.FlowState;
            options.ExecutionLeaseDuration = settings.LeaseDuration;
            options.ExecutionLeaseRenewInterval = settings.LeaseRenewInterval;

            // A transport that can deliver a wake-up later would end the delivery and sleep without a process.
            options.TimerInProcessThreshold = CrashWorkerContract.Nap;
        });

        asyncResponse.WithDurableFlow<CrashSuiteFlow, CrashSuiteInput>();
        asyncResponse.WithDurableFlow<CrashSuiteChildFlow, CrashSuiteInput>();
        asyncResponse.WithDurableFlow<CrashSuiteWaitingFlow, CrashSuiteWaitInput>();

        // Last, so it replaces the forward WithPostgreSqlDurableFlows registered. Same lifetime as
        // the concrete store (singleton), which the startup validator insists on.
        builder.Services.Replace(ServiceDescriptor.Singleton(provider => CrashingFlowStateStore.Wrap(
            provider.GetRequiredService<PostgreSqlFlowStateStore>(),
            provider.GetRequiredService<CrashSuiteJournal>(),
            settings,
            provider.GetRequiredService<WaitCrash>())));

        return builder.Build();
    }

    /// <summary>
    /// The transport of the scenario. What a dead worker held is redelivered once the hold on it has run out, which is
    /// <see cref="CrashWorkerSettings.LockTimeout"/> on each of them.
    /// </summary>
    private static void AddTransport(IServiceCollection services, AsyncResponseRegistrationBuilder asyncResponse, CrashWorkerSettings settings)
    {
        switch (settings.Transport)
        {
            case CrashWorkerContract.Transports.PostgreSql:
                asyncResponse.WithPostgreSqlTransport(options =>
                {
                    options.SchemaName = settings.Schema;
                    options.MessageTable = CrashWorkerContract.Tables.TransportMessages;
                    options.NotificationChannel = $"{settings.Schema}_notify";
                    options.WorkerQueue = CrashWorkerContract.WorkerQueue;
                    options.LockTimeout = settings.LockTimeout;
                    options.WorkerSubscriber.MaxDeliveryAttempts = settings.MaxDeliveryAttempts;
                    options.WorkerSubscriber.RedeliveryDelay = settings.RedeliveryDelay;
                    options.WorkerSubscriber.EmptyPollDelay = TimeSpan.FromMilliseconds(100);
                });
                break;

            case CrashWorkerContract.Transports.Nats:
                services.AddSingleton<INatsConnection>(_ => new NatsConnection(new NatsOpts { Url = settings.TransportUrl! }));
                asyncResponse.WithNatsTransport(options =>
                {
                    options.SubjectPrefix = settings.Schema;
                    options.AckWait = settings.LockTimeout;
                    options.WorkerSubscriber.MaxDeliveryAttempts = settings.MaxDeliveryAttempts;
                });
                break;

            case CrashWorkerContract.Transports.Sqs:
                asyncResponse.WithSqsTransport(options =>
                {
                    options.ServiceUrl = settings.TransportUrl;
                    options.Region = "us-east-1";
                    options.AccessKey = "test";
                    options.SecretKey = "test";
                    options.CreateQueues = true;
                    options.WorkerQueue = CrashWorkerContract.SqsQueue(settings.Schema, "worker");
                    options.ResponseQueue = CrashWorkerContract.SqsQueue(settings.Schema, "response");
                    options.MaxReceiveCount = settings.MaxDeliveryAttempts;
                    options.WorkerSubscriber.VisibilityTimeout = settings.LockTimeout;
                    options.WorkerSubscriber.VisibilityRenewalInterval = settings.LockTimeout / 3;

                    // A dead process leaves its last receive open at the service, which may still hand a message to it.
                    options.ReceiveWaitTime = TimeSpan.FromSeconds(1);
                });
                break;

            default:
                throw new InvalidOperationException($"{CrashWorkerContract.Env.Transport} has unknown value '{settings.Transport}'.");
        }
    }

    /// <summary>The system's clock, but ahead of it. Its timers run as fast as they always do.</summary>
    private sealed class ClockAhead(TimeSpan by) : TimeProvider
    {
        public override DateTimeOffset GetUtcNow() => base.GetUtcNow() + by;
    }
}
