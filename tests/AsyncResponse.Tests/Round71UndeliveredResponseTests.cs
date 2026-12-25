using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using MongoDB.Driver;
using Moq;
using NATS.Client.Core;
using Npgsql;
using StackExchange.Redis;
using System.Collections.Concurrent;
using Xunit;

namespace AsyncResponse.Tests;

/// <summary>
/// A job that answers every exception with <c>SetException</c>, that of its own <c>SetResponse</c> included. When this one
/// says that the response could not be delivered, the job has not failed: nothing is published, and it is thrown again.
/// </summary>
public sealed class Round71UndeliveredResponseTests
{
    private static readonly TimeSpan HangGuard = TimeSpan.FromSeconds(30);
    private const string Id = "order-1";

    public static TheoryData<string> Channels => ["in-memory", "Redis", "NATS", "PostgreSQL", "SQL Server", "MongoDB"];

    /// <summary>No server is there. A channel that looks for one ends with an exception of its own.</summary>
    [Theory]
    [MemberData(nameof(Channels))]
    public async Task NoChannelMakesAFailureOfIt(string channel)
    {
        await using var provider = BuildWithChannel(channel);
        var undelivered = Unconfirmed(Id);

        var thrown = await Record.ExceptionAsync(() => provider.GetRequiredService<IAsyncResponsePublisher>().SetException(undelivered, Id).WaitAsync(HangGuard));

        Assert.Same(undelivered, thrown);
    }

    [Theory]
    [InlineData("nobody could tell who waits")]
    [InlineData("the same, inside the job's own exception")]
    [InlineData("the same, among several exceptions")]
    [InlineData("the registrations could not be read")]
    [InlineData("its recovery callback failed")]
    [InlineData("the channel was out of reach")]
    [InlineData("the same, inside another exception")]
    public async Task AResponseThatCouldNotBeDelivered_IsNoFailureOfItsJob(string why)
    {
        var callbacks = new Callbacks();
        await using var provider = Build(callbacks);
        await RegisterAsync(provider);
        Exception exception = why switch
        {
            "nobody could tell who waits" => Unconfirmed(Id),
            "the same, inside the job's own exception" => new ApplicationException("the job failed", new InvalidOperationException("at its last step", Unconfirmed(Id))),
            "the same, among several exceptions" => new AggregateException(new TimeoutException("something else"), new ApplicationException("the last step", Unconfirmed(Id))),
            "the registrations could not be read" => new RecoveryStateUnreadableException(Id, 1),
            "its recovery callback failed" => new RecoveryCallbackFailedException(Id, 1, new TimeoutException("what it needs was away")),
            "the channel was out of reach" => OutOfReach(),
            _ => new ApplicationException("the job failed", OutOfReach())
        };

        var thrown = await Record.ExceptionAsync(() => provider.GetRequiredService<IAsyncResponsePublisher>().SetException(exception, Id).WaitAsync(HangGuard));

        Assert.Same(exception, thrown);
        Assert.Empty(callbacks.Failures);
        Assert.Single(await provider.GetRequiredService<IRecoveryStateStore>().GetAllAsync(Id));
    }

    [Theory]
    [InlineData("the job's own")]
    [InlineData("another response could not be delivered")] // the job has published to somebody else as well
    [InlineData("the registrations of another id could not be read")]
    [InlineData("the recovery callback of another id failed")]
    [InlineData("a timeout like the channel's")]
    public async Task EveryOtherException_IsTheJobsFailure(string which)
    {
        var callbacks = new Callbacks();
        await using var provider = Build(callbacks);
        await RegisterAsync(provider);
        Exception exception = which switch
        {
            "another response could not be delivered" => Unconfirmed("order-2"),
            "the registrations of another id could not be read" => new RecoveryStateUnreadableException("order-2", 1),
            "the recovery callback of another id failed" => new RecoveryCallbackFailedException("order-2", 1, new TimeoutException("what it needs was away")),
            "a timeout like the channel's" => new TimeoutException("no answer in time"),
            _ => new ApplicationException("the job failed", new InvalidOperationException("at its last step"))
        };

        await provider.GetRequiredService<IAsyncResponsePublisher>().SetException(exception, Id).WaitAsync(HangGuard);

        Assert.Same(exception, Assert.Single(callbacks.Failures));
    }

    /// <summary>One wait after the other takes the id while it is answered, and none is there when the response goes out.</summary>
    [Theory]
    [InlineData("a response")]
    [InlineData("a response off the wire")]
    [InlineData("a failure")]
    public async Task InMemory_AResponseThatReachesNobody_IsNoFailureOfItsJob(string what)
    {
        var callbacks = new Callbacks();
        await using var provider = Build(callbacks, services => services.AddSingleton<IRecoveryStateStore>(new AnotherWaitEachTime()));
        var publisher = provider.GetRequiredService<IAsyncResponsePublisher>();

        var undelivered = await Record.ExceptionAsync(() => (what switch
        {
            "a response" => publisher.SetResponse(new OperationResult { Status = OperationStatus.Completed }, Id),
            "a response off the wire" => provider.GetRequiredService<IRawAsyncResponsePublisher>().SetRawResponseJson("""{"Status":2}""", Id),
            _ => publisher.SetException(new ApplicationException("the job failed"), Id)
        }).WaitAsync(HangGuard));

        Assert.Equal(Id, Assert.IsType<RecoveryStateUnconfirmedException>(undelivered).CorrelationId);
        Assert.Same(undelivered, await Record.ExceptionAsync(() => publisher.SetException(undelivered!, Id).WaitAsync(HangGuard)));
        Assert.Empty(callbacks.Failures);
    }

    [Fact]
    public async Task AWaiterThatIsBack_GetsTheResponseOfTheNextRun_AndNoFailureBefore()
    {
        await using var provider = Build(new Callbacks());
        var publisher = provider.GetRequiredService<IAsyncResponsePublisher>();
        await using var waiter = await provider.GetRequiredService<IAsyncResponseSubscriber>().CreateResponseWaiter<OperationResult>(Id, timeout: TimeSpan.FromMinutes(5));

        await Assert.ThrowsAsync<RecoveryStateUnconfirmedException>(() => RunAsync(static () => throw Unconfirmed(Id)));
        Assert.False(waiter.ResponseTask.IsCompleted);
        await RunAsync(() => publisher.SetResponse(new OperationResult { Status = OperationStatus.Completed }, Id));

        Assert.Equal(OperationStatus.Completed, (await waiter.ResponseTask.WaitAsync(HangGuard)).Status);

        async Task RunAsync(Func<Task> publishResponse)
        {
            try
            {
                await publishResponse();
            }
            catch (Exception ex)
            {
                await publisher.SetException(ex, Id);
                throw;
            }
        }
    }

    // ---------------------------------------------------------------- helpers

    private static RecoveryStateUnconfirmedException Unconfirmed(string correlationId) => new(correlationId, new TimeoutException("no answer in time"));

    private static TimeoutException OutOfReach()
    {
        var exception = new TimeoutException("the channel has not answered in time");
        ChannelOutage.Mark(exception);
        return exception;
    }

    private static ServiceProvider Build(Callbacks callbacks, Action<IServiceCollection>? extra = null)
    {
        var services = new ServiceCollection();
        services.AddSingleton(typeof(ILogger<>), typeof(NullLogger<>));
        services.AddSingleton<ICallbacks>(callbacks);
        services.AddAsyncResponse().WithInMemoryChannel();
        extra?.Invoke(services);
        return services.BuildServiceProvider();
    }

    private static ServiceProvider BuildWithChannel(string channel)
    {
        var services = new ServiceCollection();
        services.AddSingleton(typeof(ILogger<>), typeof(NullLogger<>));
        var builder = services.AddAsyncResponse();
        _ = channel switch
        {
            "Redis" => builder.WithRedisChannel(),
            "NATS" => builder.WithNatsChannel(),
            "PostgreSQL" => builder.WithPostgreSqlChannel(),
            "SQL Server" => builder.WithSqlServerChannel(options => options.ConnectionString = "Server=127.0.0.1,1;User Id=x;Password=x;Connect Timeout=1"),
            "MongoDB" => builder.WithMongoDbChannel(),
            _ => builder.WithInMemoryChannel()
        };
        services.AddSingleton(Mock.Of<IConnectionMultiplexer>());
        services.AddSingleton<INatsConnection>(_ => new NatsConnection(new NatsOpts { Url = "nats://127.0.0.1:1" }));
        services.AddSingleton(_ => NpgsqlDataSource.Create("Host=127.0.0.1;Port=1;Username=x;Password=x"));
        services.AddSingleton(_ => new MongoClient("mongodb://127.0.0.1:1/?serverSelectionTimeoutMS=1000").GetDatabase("round71"));
        return services.BuildServiceProvider();
    }

    /// <summary>What a wait whose process has died leaves behind.</summary>
    private static Task RegisterAsync(IServiceProvider provider)
        => provider.GetRequiredService<IRecoveryStateStore>().SaveAsync(Id, Registration(), TimeSpan.FromDays(7));

    private static RecoveryState Registration() => new()
    {
        RegistrationId = Guid.NewGuid(),
        CorrelationId = Id,
        PayloadTypeFullName = typeof(OperationResult).FullName,
        RegisteredAtUtc = DateTime.UtcNow,
        FailureCallback = CallbackExpressionConverter.ToReflectionCall<ICallbacks>(callbacks => callbacks.FailAsync(Placeholder.Exception()))
    };

    private sealed class AnotherWaitEachTime : IRecoveryStateStore
    {
        public Task<IReadOnlyList<RecoveryState>> GetAllAsync(string correlationId, CancellationToken cancellationToken = default)
            => Task.FromResult<IReadOnlyList<RecoveryState>>([Registration()]);

        public Task SaveAsync(string correlationId, RecoveryState state, TimeSpan ttl, CancellationToken cancellationToken = default) => Task.CompletedTask;

        public Task<bool> TryDeleteAsync(string correlationId, Guid registrationId, CancellationToken cancellationToken = default) => Task.FromResult(true);
    }

    public interface ICallbacks
    {
        Task FailAsync(Exception failure);
    }

    private sealed class Callbacks : ICallbacks
    {
        public ConcurrentQueue<Exception> Failures { get; } = new();

        public Task FailAsync(Exception failure)
        {
            Failures.Enqueue(failure);
            return Task.CompletedTask;
        }
    }
}
