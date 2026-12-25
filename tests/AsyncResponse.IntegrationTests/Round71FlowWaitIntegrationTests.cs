using AsyncResponse.Channels.NATS;
using AsyncResponse.Conformance;
using AsyncResponse.Transports.NATS;
using AsyncResponse.Transports.PostgreSQL;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using NATS.Client.Core;
using NATS.Client.JetStream;
using NATS.Client.JetStream.Models;
using NATS.Client.KeyValueStore;
using NATS.Net;
using Npgsql;
using System.Collections.Concurrent;
using System.Diagnostics;
using Xunit;

namespace AsyncResponse.IntegrationTests;

/// <summary>
/// Durable flows that wait, against real servers: one that comes to its wait while the response channel is out of reach, and
/// one that waits for longer than the broker keeps its wake-up.
/// </summary>
[Collection(DataCollection.Name)]
[Trait(Batches.Trait, Batches.Data)]
public sealed class Round71FlowWaitIntegrationTests(DataBatchFixture fixture)
{
    private static readonly TimeSpan Generous = TimeSpan.FromSeconds(60);

    private readonly string _name = "r71wait" + Guid.NewGuid().ToString("N")[..12];

    /// <summary>
    /// NATS carries the responses only, and goes away. The flow's request is not sent, its delivery does not fail, and a job
    /// that needs no NATS runs in the only place there is. Once NATS is back the flow goes on by itself.
    /// </summary>
    [Fact]
    public async Task AFlowWhoseChannelIsAway_HoldsUpNobody_AndGoesOnWithIt()
    {
        var server = new Uri(fixture.NatsConnectionString);
        await using var proxy = new FaultProxy(server.Host, server.Port);
        await using var connection = new NatsConnection(new NatsOpts { Url = $"nats://{proxy.Host}:{proxy.Port}" });
        await connection.ConnectAsync();
        await using var database = NpgsqlDataSource.Create(fixture.PostgreSqlConnectionString);
        var builder = NewHost();
        builder.Services.AddSingleton<INatsConnection>(connection);
        builder.Services.AddSingleton(database);
        builder.Services.AddAsyncResponse()
            .WithNatsChannel(options => (options.SubjectPrefix, options.RecoveryBucket) = (_name, _name))
            .WithPostgreSqlTransport(options => (options.SchemaName, options.NotificationChannel) = (_name, _name))
            .WithInMemoryDurableFlows()
            .WithDurableFlow<Round71WaitFlow, Round71WaitInput>();
        using var host = builder.Build();
        await host.StartAsync();
        try
        {
            var remote = host.Services.GetRequiredService<Round71WaitRemote>();
            var flows = host.Services.GetRequiredService<IDurableFlows>();
            proxy.Cut();
            await EventuallyAsync(() => connection.ConnectionState != NatsConnectionState.Open, "the connection is not lost");

            // The channel gives a registration as long as the step may take.
            var flow = await flows.StartAsync<Round71WaitFlow, Round71WaitInput>(new Round71WaitInput(Seconds: 10));
            await EventuallyAsync(() => remote.Entered >= 1, "the flow has not begun");
            await host.Services.GetRequiredService<IAsyncResponseBuilder>().EnqueueWorkerAsync<IRound71WaitPlainJob>(job => job.RunAsync());
            await EventuallyAsync(() => remote.PlainJobs == 1, "the other job waits for the channel");
            Assert.Empty(remote.Requests);

            proxy.Restore();
            await EventuallyAsync(() => remote.Requests.Count == 1, "the request was not sent when the channel was back");
            await host.Services.GetRequiredService<IAsyncResponsePublisher>().SetResponse(new Round71WaitAnswer(), remote.Requests.Single());
            await EventuallyAsync(async () => (await flows.GetStateAsync(flow))?.Status is FlowRunStatus.Succeeded, "the flow has not ended");
            Assert.Equal((1, 1), (remote.Entered, (await flows.GetStateAsync(flow))!.Attempts));
        }
        finally
        {
            proxy.Restore();
            await host.StopAsync();
            await connection.CreateKeyValueStoreContext().DeleteStoreAsync(_name);
            await using var drop = database.CreateCommand($"DROP SCHEMA IF EXISTS \"{_name}\" CASCADE;");
            await drop.ExecuteNonQueryAsync();
        }
    }

    /// <summary>
    /// The stream drops each message after 35 seconds, in hand or not. A flow that waits for longer has a fresh one by then,
    /// and has asked only once.
    /// </summary>
    [Fact]
    public async Task AWaitThatOutlastsItsMessage_GoesOnUnderAFreshOne()
    {
        await using var connection = new NatsConnection(new NatsOpts { Url = fixture.NatsConnectionString });
        await connection.ConnectAsync();
        var jetStream = connection.CreateJetStreamContext();
        var schema = new NatsTransportSubjectSchema(new NatsAsyncResponseTransportOptions { SubjectPrefix = _name });
        await jetStream.CreateStreamAsync(new StreamConfig(schema.WorkerStream, [schema.WorkerSubject])
        {
            Retention = StreamConfigRetention.Workqueue,
            Discard = StreamConfigDiscard.New,
            MaxMsgs = 100_000,
            MaxAge = TimeSpan.FromSeconds(35),
            DuplicateWindow = TimeSpan.FromSeconds(30)
        });
        var builder = NewHost();
        builder.Services.AddSingleton<INatsConnection>(connection);
        builder.Services.AddAsyncResponse()
            .WithInMemoryChannel()
            .WithNatsTransport(options => options.SubjectPrefix = _name)
            .WithInMemoryDurableFlows()
            .WithDurableFlow<Round71WaitFlow, Round71WaitInput>();
        using var host = builder.Build();
        await host.StartAsync();
        try
        {
            var remote = host.Services.GetRequiredService<Round71WaitRemote>();
            var flows = host.Services.GetRequiredService<IDurableFlows>();
            var flow = await flows.StartAsync<Round71WaitFlow, Round71WaitInput>(new Round71WaitInput(Seconds: 600));
            await EventuallyAsync(() => remote.Requests.Count == 1, "the flow has not asked");

            await EventuallyAsync(() => remote.Entered == 2, "nothing has replaced the message of the waiting flow");
            await EventuallyAsync(
                async () => (await jetStream.GetStreamAsync(schema.WorkerStream)).Info.State is { Messages: 1, FirstSeq: 2 },
                "the stream does not have the fresh message only");
            Assert.Equal(FlowRunStatus.Running, (await flows.GetStateAsync(flow))!.Status);

            await host.Services.GetRequiredService<IAsyncResponsePublisher>().SetResponse(new Round71WaitAnswer(), remote.Requests.Single());
            await EventuallyAsync(async () => (await flows.GetStateAsync(flow))?.Status is FlowRunStatus.Succeeded, "the flow has not ended");
            Assert.Single(remote.Requests);
        }
        finally
        {
            await host.StopAsync();
            foreach (var stream in new[] { schema.WorkerStream, schema.ResponseStream, schema.DeadLetterStream })
                await DeleteAsync(jetStream, stream);
        }
    }

    private static HostApplicationBuilder NewHost()
    {
        var builder = Host.CreateApplicationBuilder(new HostApplicationBuilderSettings { DisableDefaults = true });
        builder.Services.AddSingleton<Round71WaitRemote>();
        builder.Services.AddTransient<IRound71WaitPlainJob, Round71WaitPlainJob>();
        return builder;
    }

    private static async Task DeleteAsync(INatsJSContext jetStream, string stream)
    {
        try
        {
            await jetStream.DeleteStreamAsync(stream);
        }
        catch (NatsJSApiException)
        {
            // It was never created.
        }
    }

    private static Task EventuallyAsync(Func<bool> condition, string otherwise) => EventuallyAsync(() => Task.FromResult(condition()), otherwise);

    private static async Task EventuallyAsync(Func<Task<bool>> condition, string otherwise)
    {
        var waiting = Stopwatch.StartNew();
        while (!await condition())
        {
            Assert.True(waiting.Elapsed < Generous, $"After {Generous}: {otherwise}.");
            await Task.Delay(50);
        }
    }
}

/// <summary>What the flow and the job of these tests have done.</summary>
public sealed class Round71WaitRemote
{
    private int _entered;
    private int _plainJobs;

    public int Entered => Volatile.Read(ref _entered);

    public int PlainJobs => Volatile.Read(ref _plainJobs);

    /// <summary>The ids of the requests that were sent.</summary>
    public ConcurrentQueue<string> Requests { get; } = new();

    public void Enter() => Interlocked.Increment(ref _entered);

    public void RunPlainJob() => Interlocked.Increment(ref _plainJobs);
}

public sealed record Round71WaitInput(int Seconds);

public sealed class Round71WaitAnswer : IAsyncResponsePayload
{
    public RecoveryAction OnRecovery() => RecoveryAction.Resume;
}

public sealed class Round71WaitFlow(Round71WaitRemote remote) : IDurableFlow<Round71WaitInput>
{
    public async Task ExecuteAsync(IDurableFlowContext flow, Round71WaitInput input)
    {
        remote.Enter();
        await flow.AwaitStepAsync<Round71WaitAnswer>("wait", request =>
        {
            remote.Requests.Enqueue(request);
            return Task.CompletedTask;
        }, TimeSpan.FromSeconds(input.Seconds));
    }
}

public interface IRound71WaitPlainJob
{
    Task RunAsync();
}

public sealed class Round71WaitPlainJob(Round71WaitRemote remote) : IRound71WaitPlainJob
{
    public Task RunAsync()
    {
        remote.RunPlainJob();
        return Task.CompletedTask;
    }
}
