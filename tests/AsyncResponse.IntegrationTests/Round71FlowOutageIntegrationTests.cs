using AsyncResponse.Conformance;
using AsyncResponse.DurableFlows.PostgreSQL;
using AsyncResponse.Transports.NATS;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using NATS.Client.Core;
using NATS.Client.JetStream;
using NATS.Net;
using Npgsql;
using System.Collections.Concurrent;
using System.Diagnostics;
using Xunit;

namespace AsyncResponse.IntegrationTests;

/// <summary>
/// A flow store that is away for longer than an execution lease lasts, for everybody or for one replica alone, while the
/// broker is there all the time: PostgreSQL behind a proxy, and the NATS transport, whose server counts every delivery of a
/// message.
/// </summary>
[Collection(DataCollection.Name)]
[Trait(Batches.Trait, Batches.Data)]
public sealed class Round71FlowOutageIntegrationTests(DataBatchFixture fixture)
{
    /// <summary>Every option has its default, so the lease lasts 60 s. The outage has to be longer than that.</summary>
    private static readonly TimeSpan Outage = TimeSpan.FromSeconds(90);

    [Fact]
    public async Task FlowsThatWait_OutliveAnOutageOfTheirStore_OnTheirFirstDelivery()
    {
        var run = Guid.NewGuid().ToString("N");
        var (prefix, bucket, schema) = ("outage" + run, "outage-" + run, "it_outage_" + run[..12]);
        var server = new NpgsqlConnectionStringBuilder(fixture.PostgreSqlConnectionString);
        await using var proxy = new FaultProxy(server.Host!, server.Port);
        await using var proxied = NpgsqlDataSource.Create(
            new NpgsqlConnectionStringBuilder(fixture.PostgreSqlConnectionString) { Host = proxy.Host, Port = proxy.Port }.ConnectionString);
        await using var nats = new NatsConnection(new NatsOpts { Url = fixture.NatsConnectionString });
        var seen = new Round71OutageSeen();

        var builder = Host.CreateApplicationBuilder(new HostApplicationBuilderSettings { DisableDefaults = true });
        builder.Services.AddSingleton(proxied); // the flow store's own; nothing else here uses PostgreSQL
        builder.Services.AddSingleton<INatsConnection>(nats);
        builder.Services.AddSingleton(seen);
        builder.Services.AddAsyncResponse()
            .WithNatsChannel(options =>
            {
                options.SubjectPrefix = prefix;
                options.RecoveryBucket = bucket;
            })
            .WithNatsTransport(options => options.SubjectPrefix = prefix)
            .WithPostgreSqlDurableFlows(options => options.SchemaName = schema)
            .WithDurableFlow<Round71OutageFlow, string>();
        using var host = builder.Build();
        await host.StartAsync();
        try
        {
            var flows = host.Services.GetRequiredService<IDurableFlows>();
            var clock = Stopwatch.StartNew(); // ahead of the timer, which begins on another thread
            var asking = await flows.StartAsync<Round71OutageFlow, string>("an answer");
            var sleeping = await flows.StartAsync<Round71OutageFlow, string>("a timer");
            await EventuallyAsync(async () => seen.Requests.ContainsKey(asking) && (await flows.GetStateAsync(sleeping))?.Steps?.ContainsKey("nap") == true);

            proxy.Cut();
            await Assert.ThrowsAnyAsync<Exception>(() => flows.GetStateAsync(asking)); // the outage reaches the store
            await Task.Delay(Outage - TimeSpan.FromSeconds(10));

            // The answer comes while the store is away; the timer is due soon after the store is back.
            await host.Services.GetRequiredService<IRawAsyncResponsePublisher>().SetRawResponseJson("""{"Status":2,"Message":"here"}""", seen.Requests[asking]);
            await Task.Delay(TimeSpan.FromSeconds(10));
            proxy.Restore();

            foreach (var id in new[] { asking, sleeping })
            {
                await EventuallyAsync(async () => (await flows.GetStateAsync(id))?.Status is not (null or FlowRunStatus.Running));
                var state = await flows.GetStateAsync(id);
                Assert.True(
                    state is { Status: FlowRunStatus.Succeeded, Attempts: 1 },
                    $"{(id == asking ? "The flow that waited for an answer" : "The flow with the timer")} is {state?.Status} after {state?.Attempts} attempts: {state?.LastMessage}");
                Assert.Equal(1, seen.Finished[id]);
            }

            Assert.InRange(clock.Elapsed, Round71OutageFlow.Nap, Round71OutageFlow.Nap + TimeSpan.FromMinutes(1));
        }
        finally
        {
            await host.StopAsync();
            await CleanUpAsync(nats, prefix, bucket, schema);
        }
    }

    /// <summary>
    /// One replica alone loses its way to the store, and does not get it back: its network is cut, or its password is no longer
    /// right. The flow that waits in it goes on in the other one, which waits for the answer to the same request.
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AFlowThatWaitsInAReplicaWithoutItsStore_GoesOnInAnotherOne(bool isRefused)
    {
        var run = Guid.NewGuid().ToString("N");
        var (prefix, bucket, schema) = ("alone" + run, "alone-" + run, "it_alone_" + run[..12]);
        var server = new NpgsqlConnectionStringBuilder(fixture.PostgreSqlConnectionString);
        await using var proxy = new FaultProxy(server.Host!, server.Port);
        await using var direct = NpgsqlDataSource.Create(fixture.PostgreSqlConnectionString);
        await using var proxied = NpgsqlDataSource.Create(
            new NpgsqlConnectionStringBuilder(fixture.PostgreSqlConnectionString) { Host = proxy.Host, Port = proxy.Port, Username = schema, Password = "for this test" }.ConnectionString);
        var seen = new Round71OutageSeen();
        using var other = NewReplica("other", direct);
        using var alone = NewReplica("alone", proxied);
        var flows = other.Services.GetRequiredService<IDurableFlows>();
        await using var nats = new NatsConnection(new NatsOpts { Url = fixture.NatsConnectionString });
        try
        {
            Assert.Null(await flows.GetStateAsync("none")); // creates the table, which the other user only uses
            await ExecuteAsync($"""
                CREATE ROLE "{schema}" LOGIN PASSWORD 'for this test';
                GRANT USAGE ON SCHEMA "{schema}" TO "{schema}";
                GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA "{schema}" TO "{schema}";
                """);
            await alone.StartAsync();
            var id = await alone.Services.GetRequiredService<IDurableFlows>().StartAsync<Round71OutageFlow, string>("an answer");
            await EventuallyAsync(() => Task.FromResult(seen.Waits.Contains("alone")));
            var request = seen.Requests[id];

            // It keeps the only place of that replica, so what the replica gives back is for the other one.
            await alone.Services.GetRequiredService<IAsyncResponseBuilder>().EnqueueWorkerAsync<IRound71OutageGuest>(static guest => guest.StayAsync());
            await EventuallyAsync(() => Task.FromResult(seen.GuestIsThere));
            await other.StartAsync();
            if (isRefused)
                await ExecuteAsync($"""ALTER ROLE "{schema}" PASSWORD 'another one'; SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE usename = '{schema}';""");
            else
                proxy.Cut();

            await EventuallyAsync(() => Task.FromResult(seen.Waits.Contains("other")));
            await other.Services.GetRequiredService<IRawAsyncResponsePublisher>().SetRawResponseJson("""{"Status":2,"Message":"here"}""", request);
            await EventuallyAsync(async () => (await flows.GetStateAsync(id))?.Status is not (null or FlowRunStatus.Running));

            Assert.Equal((FlowRunStatus.Succeeded, request, 1), ((await flows.GetStateAsync(id))!.Status, seen.Requests[id], seen.Finished[id]));
        }
        finally
        {
            seen.GuestLeaves.TrySetResult();
            proxy.Restore();
            await alone.StopAsync();
            await other.StopAsync();
            await CleanUpAsync(nats, prefix, bucket, schema);
            await ExecuteAsync($"""DROP OWNED BY "{schema}"; DROP ROLE "{schema}";""");
        }

        IHost NewReplica(string name, NpgsqlDataSource ledgers)
        {
            var builder = Host.CreateApplicationBuilder(new HostApplicationBuilderSettings { DisableDefaults = true });
            builder.Services.AddSingleton(ledgers);
            builder.Services.AddSingleton<INatsConnection>(_ => new NatsConnection(new NatsOpts { Url = fixture.NatsConnectionString }));
            builder.Services.AddSingleton(seen);
            builder.Services.AddSingleton<IRound71OutageGuest, Round71OutageGuest>();
            builder.Services.AddSingleton<IDurableFlowExecutionObserver>(new Round71OutageObserver(seen, name));
            builder.Services.AddAsyncResponse()
                .WithNatsChannel(options =>
                {
                    options.SubjectPrefix = prefix;
                    options.RecoveryBucket = bucket;
                })
                .WithNatsTransport(options =>
                {
                    options.SubjectPrefix = prefix;
                    options.WorkerSubscriber.RedeliveryDelay = TimeSpan.FromSeconds(1);
                })
                .WithPostgreSqlDurableFlows(options =>
                {
                    options.SchemaName = schema;
                    options.ExecutionLeaseDuration = TimeSpan.FromSeconds(15);
                    options.ExecutionLeaseRenewInterval = TimeSpan.FromSeconds(5);
                    options.MaxLeaseContentionWait = TimeSpan.FromSeconds(5);
                })
                .WithDurableFlow<Round71OutageFlow, string>();
            return builder.Build();
        }

        async Task ExecuteAsync(string sql)
        {
            await using var command = direct.CreateCommand(sql);
            await command.ExecuteNonQueryAsync();
        }
    }

    private static async Task EventuallyAsync(Func<Task<bool>> condition)
    {
        var clock = Stopwatch.StartNew();
        while (true)
        {
            try
            {
                if (await condition())
                    return;
            }
            catch (NpgsqlException) when (clock.Elapsed < TimeSpan.FromSeconds(30))
            {
                // A pooled connection from before the cut.
            }

            Assert.True(clock.Elapsed < TimeSpan.FromMinutes(1), "It had not happened after a minute.");
            await Task.Delay(100);
        }
    }

    private async Task CleanUpAsync(NatsConnection nats, string prefix, string bucket, string schema)
    {
        var streams = new NatsTransportSubjectSchema(new NatsAsyncResponseTransportOptions { SubjectPrefix = prefix });
        var jetStream = nats.CreateJetStreamContext();
        foreach (var stream in new[] { streams.WorkerStream, streams.ResponseStream, streams.DeadLetterStream, "KV_" + bucket })
        {
            try
            {
                await jetStream.DeleteStreamAsync(stream);
            }
            catch (NatsJSApiException)
            {
                // Nobody has created it.
            }
        }

        await using var direct = NpgsqlDataSource.Create(fixture.PostgreSqlConnectionString);
        await using var drop = direct.CreateCommand($"DROP SCHEMA IF EXISTS \"{schema}\" CASCADE");
        await drop.ExecuteNonQueryAsync();
    }
}

/// <summary>What the flows of <see cref="Round71FlowOutageIntegrationTests"/> have done.</summary>
public sealed class Round71OutageSeen
{
    /// <summary>The correlation id of each flow's request.</summary>
    public ConcurrentDictionary<string, string> Requests { get; } = new();

    /// <summary>How often each flow has come to its last step.</summary>
    public ConcurrentDictionary<string, int> Finished { get; } = new();

    /// <summary>The replica of each wait that has begun.</summary>
    public ConcurrentQueue<string> Waits { get; } = new();

    /// <summary>Whether a <see cref="Round71OutageGuest"/> runs, and what ends it.</summary>
    public volatile bool GuestIsThere;

    public TaskCompletionSource GuestLeaves { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
}

public interface IRound71OutageGuest
{
    Task StayAsync();
}

/// <summary>A job that keeps its place until the test ends it.</summary>
public sealed class Round71OutageGuest(Round71OutageSeen seen) : IRound71OutageGuest
{
    public Task StayAsync()
    {
        seen.GuestIsThere = true;
        return seen.GuestLeaves.Task;
    }
}

internal sealed class Round71OutageObserver(Round71OutageSeen seen, string replica) : IDurableFlowExecutionObserver
{
    public ValueTask OnStepWaitingAsync(DurableFlowStepEvent step)
    {
        seen.Waits.Enqueue(replica);
        return default;
    }
}

/// <summary>Waits for an answer or for a timer, and does one thing after that.</summary>
public sealed class Round71OutageFlow(Round71OutageSeen seen) : IDurableFlow<string>
{
    public static readonly TimeSpan Nap = TimeSpan.FromSeconds(100);

    public async Task ExecuteAsync(IDurableFlowContext flow, string waitsFor)
    {
        if (waitsFor == "a timer")
        {
            await flow.DelayAsync("nap", Nap);
        }
        else
        {
            await flow.AwaitStepAsync<ConformanceResult>("ask", id =>
            {
                seen.Requests[flow.FlowId] = id;
                return Task.CompletedTask;
            });
        }

        await flow.StepAsync("after", () =>
        {
            seen.Finished.AddOrUpdate(flow.FlowId, 1, static (_, count) => count + 1);
            return Task.CompletedTask;
        });
    }
}
