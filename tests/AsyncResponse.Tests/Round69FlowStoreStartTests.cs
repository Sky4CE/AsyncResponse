using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Xunit;

namespace AsyncResponse.Tests;

/// <summary>
/// Round 69, a flow store or a response channel that refuses what it finds while the host starts. The
/// refusal is final, because the subscribers start right after the check; an application that creates or
/// migrates its table has to do that earlier. The check is the engine's, so it holds for everything that can
/// refuse; the store here stands for all of it. The same with the real host and real servers is in
/// <c>Round69RelationalStoresIntegrationTests</c>.
/// </summary>
public sealed class Round69FlowStoreStartTests
{
    private static readonly TimeSpan HangGuard = TimeSpan.FromSeconds(30);

    /// <summary>
    /// The host calls <c>StartingAsync</c> of every service before the first <c>StartAsync</c>, in whatever
    /// order they are registered, and also when it starts them all at once.
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ATableTheApplicationMigratesInStartingAsync_IsFoundRight(bool concurrently)
    {
        var store = new RefusingStore();
        await using var services = BuildServices(store, after: new ApplicationService { Starting = store.PutRightAsync });
        var host = new GenericHost(services) { StartsConcurrently = concurrently };

        await host.StartAsync();

        Assert.Equal(1, store.Looks);
        await host.StopAsync();
    }

    /// <summary>The other way: a service that the host starts ahead of the library's.</summary>
    [Fact]
    public async Task ATableMigratedByAServiceRegisteredFirst_IsFoundRight()
    {
        var store = new RefusingStore();
        await using var services = BuildServices(store, before: new ApplicationService { Start = store.PutRightAsync });
        var host = new GenericHost(services);

        await host.StartAsync();

        Assert.Equal(1, store.Looks);
        await host.StopAsync();
    }

    /// <summary>
    /// A host that takes jobs and then does not start costs each of them a delivery attempt, and again at
    /// every restart, until they are dead-lettered. It does not drain either: the real host is disposed after
    /// a failed start, not stopped. So nothing that takes a job may have started when the start fails, also not
    /// when the application has hosted services of its own, which need not have anything to do with the table.
    /// </summary>
    [Fact]
    public async Task ARefusedStart_RunsNoJob()
    {
        var job = new Job();
        // Registered last: where it is started at all, a worker that took the job has the time to run it.
        var application = new ApplicationService { Start = () => job.HasRun.WaitAsync(HangGuard) };
        await using var services = BuildServices(new RefusingStore(), after: application, job);
        await services.GetRequiredService<IAsyncResponseBuilder>().EnqueueWorkerAsync<IJob>(target => target.RunAsync());
        var host = new GenericHost(services);

        await Assert.ThrowsAsync<InvalidOperationException>(host.StartAsync);

        Assert.False(job.HasRun.IsCompleted);
        Assert.IsType<AsyncResponseStartupValidator>(host.Started[^1]);
    }

    /// <summary>Nobody asks a second time, so the refusal also says where the application can still put it right.</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ARefusal_NamesTheWaysOut(bool ofTheChannel)
    {
        var refusing = new RefusingStore();
        await using var services = BuildServices(ofTheChannel ? new RefusingStore { Refuses = false } : refusing, after: new ApplicationService(), channel: ofTheChannel ? refusing : null);

        var refusal = await Assert.ThrowsAsync<InvalidOperationException>(new GenericHost(services).StartAsync);

        Assert.StartsWith(RefusingStore.Refusal, refusal.Message, StringComparison.Ordinal);
        Assert.Contains("IHostedLifecycleService.StartingAsync", refusal.Message, StringComparison.Ordinal);
        Assert.Contains("registered before AddAsyncResponse()", refusal.Message, StringComparison.Ordinal);
        Assert.Equal(1, refusing.Looks);
    }

    /// <summary>A start that is being cancelled is a cancellation, whatever the look would have found.</summary>
    [Fact]
    public async Task ACancelledStart_IsNoRefusal()
    {
        using var start = new CancellationTokenSource();
        await using var services = BuildServices(new RefusingStore { OnLook = start.Cancel });

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => new GenericHost(services).StartAsync(start.Token));
    }

    // ------------------------------------------------------------------------------- helpers

    private static ServiceProvider BuildServices(
        RefusingStore store,
        ApplicationService? after = null,
        Job? job = null,
        ApplicationService? before = null,
        RefusingStore? channel = null)
    {
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddSingleton(store);
        services.AddSingleton<IJob>(job ?? new Job());
        if (before is not null)
            services.AddSingleton<IHostedService>(before);
        services.AddAsyncResponse().WithInMemoryChannel().WithInMemoryTransport().WithDurableFlows<RefusingStore>();
        if (channel is not null)
            services.AddSingleton<IResponseChannelStartupProbe>(channel);
        if (after is not null)
            services.AddSingleton<IHostedService>(after);
        return services.BuildServiceProvider();
    }

    /// <summary>
    /// The start of Microsoft.Extensions.Hosting's <c>Host</c>, which the unit tests do not reference: every
    /// service is constructed, then <c>StartingAsync</c>, <c>StartAsync</c> and <c>StartedAsync</c> go over
    /// all of them, one after another or at once, and the first round that throws ends the start. What had
    /// started by then is not stopped: <c>RunAsync</c> only disposes such a host.
    /// </summary>
    private sealed class GenericHost(IServiceProvider services)
    {
        public bool StartsConcurrently { get; init; }

        /// <summary>The services whose <c>StartAsync</c> was called, in that order.</summary>
        public List<IHostedService> Started { get; } = [];

        public Task StartAsync() => StartAsync(CancellationToken.None);

        public async Task StartAsync(CancellationToken cancellationToken)
        {
            var hosted = services.GetServices<IHostedService>().ToArray();
            var lifecycle = hosted.OfType<IHostedLifecycleService>().ToArray();
            await ForEachAsync(lifecycle, service => service.StartingAsync(cancellationToken));
            await ForEachAsync(hosted, service =>
            {
                Started.Add(service);
                return service.StartAsync(cancellationToken);
            });
            await ForEachAsync(lifecycle, service => service.StartedAsync(cancellationToken));
        }

        public async Task StopAsync()
        {
            foreach (var service in Enumerable.Reverse(Started))
                await service.StopAsync(CancellationToken.None).WaitAsync(HangGuard);
        }

        private async Task ForEachAsync<T>(T[] targets, Func<T, Task> call)
        {
            if (StartsConcurrently)
            {
                await Task.WhenAll(targets.Select(call)).WaitAsync(HangGuard);
                return;
            }

            foreach (var target in targets)
                await call(target).WaitAsync(HangGuard);
        }
    }

    /// <summary>A hosted service of the application's: what it does happens while the host starts.</summary>
    private sealed class ApplicationService : IHostedLifecycleService
    {
        public Func<Task> Starting { get; init; } = static () => Task.CompletedTask;
        public Func<Task> Start { get; init; } = static () => Task.CompletedTask;

        public Task StartingAsync(CancellationToken cancellationToken) => Starting();
        public Task StartAsync(CancellationToken cancellationToken) => Start();
        public Task StartedAsync(CancellationToken cancellationToken) => Task.CompletedTask;
        public Task StoppingAsync(CancellationToken cancellationToken) => Task.CompletedTask;
        public Task StopAsync(CancellationToken cancellationToken) => Task.CompletedTask;
        public Task StoppedAsync(CancellationToken cancellationToken) => Task.CompletedTask;
    }

    public interface IJob
    {
        Task RunAsync();
    }

    private sealed class Job : IJob
    {
        private readonly TaskCompletionSource _run = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public Task HasRun => _run.Task;

        public Task RunAsync()
        {
            _run.TrySetResult();
            return Task.CompletedTask;
        }
    }

    /// <summary>A store, or a channel, whose server is set up wrong until somebody puts it right.</summary>
    private sealed class RefusingStore : IFlowStateStore, IFlowStateStoreStartupProbe, IResponseChannelStartupProbe
    {
        public const string Refusal = "The table 'flows' has no 'lease_id' column.";

        private int _looks;

        public bool Refuses { get; set; } = true;

        public Action OnLook { get; init; } = static () => { };

        public int Looks => Volatile.Read(ref _looks);

        /// <summary>The application's migration.</summary>
        public async Task PutRightAsync()
        {
            await Task.Yield();
            Refuses = false;
        }

        public Task VerifyConfigurationAsync(CancellationToken cancellationToken)
        {
            Interlocked.Increment(ref _looks);
            OnLook();
            cancellationToken.ThrowIfCancellationRequested();
            return Refuses ? Task.FromException(new InvalidOperationException(Refusal)) : Task.CompletedTask;
        }

        public Task<FlowState?> LoadAsync(string flowId, CancellationToken cancellationToken = default) => throw new NotSupportedException();
        public Task<bool> TryCreateAsync(string flowId, FlowState state, TimeSpan ttl, CancellationToken cancellationToken = default) => throw new NotSupportedException();
        public Task<bool> TryUpdateAsync(string flowId, FlowState state, long expectedRevision, TimeSpan ttl, string? leaseId = null, CancellationToken cancellationToken = default) => throw new NotSupportedException();
        public Task<bool> TryAcquireLeaseAsync(string flowId, string leaseId, TimeSpan leaseDuration, CancellationToken cancellationToken = default) => throw new NotSupportedException();
        public Task<bool> TryRenewLeaseAsync(string flowId, string leaseId, TimeSpan leaseDuration, CancellationToken cancellationToken = default) => throw new NotSupportedException();
        public Task ReleaseLeaseAsync(string flowId, string leaseId, CancellationToken cancellationToken = default) => throw new NotSupportedException();
        public Task<bool> TryDeleteAsync(string flowId, CancellationToken cancellationToken = default) => throw new NotSupportedException();
    }
}
