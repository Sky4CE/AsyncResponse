using System.Collections.Concurrent;
using System.Diagnostics;
using System.Text.Json;
using AsyncResponse.Channels.PostgreSQL;
using AsyncResponse.Conformance;
using AsyncResponse.DurableFlows.PostgreSQL;
using AsyncResponse.Transports.PostgreSQL;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Npgsql;
using Xunit;

namespace AsyncResponse.IntegrationTests;

/// <summary>
/// A real failover on PostgreSQL, behind one address that follows the primary, as a cluster endpoint, a DNS
/// name or a failover group does. The standby is promoted, and the former primary is back as a readable server
/// before the address has moved. Connections opened in that time lead to it, and stay in the pools.
/// </summary>
[Collection(DataCollection.Name)]
[Trait(Batches.Trait, Batches.Data)]
public sealed class Round70PostgreSqlFailoverIntegrationTests(DataBatchFixture fixture, ITestOutputHelper output)
{
    /// <summary>How long a step of the failover may take on a busy machine. None takes more than a second or two by itself.</summary>
    private static readonly TimeSpan StepGuard = TimeSpan.FromSeconds(60);

    /// <summary>
    /// How long a host may take to work again after the address has moved. It empties its pool at most every ten
    /// seconds, and a run it was executing meanwhile is leased for ten. Connections that nobody closes stay for
    /// five minutes when they are idle, and for an hour when they are not.
    /// </summary>
    private static readonly TimeSpan RecoveryGuard = TimeSpan.FromSeconds(90);

    /// <summary>Runs to start on every host once the address has moved.</summary>
    private const int RunsAfterwards = 8;

    /// <summary>
    /// One failover, three hosts side by side: PostgreSQL holds the ledgers of the first; of the second also the
    /// jobs; of the third the answers too, all over one pool. Every run that a host has accepted ends, whether
    /// before, during or after the failover, and each host accepts runs again soon after the address has moved.
    /// </summary>
    [Fact]
    public async Task AfterAFailoverBehindOneAddress_EveryAcceptedRunEnds()
    {
        await using var first = Server(fixture.PostgreSqlPair.First);
        await using var second = Server(fixture.PostgreSqlPair.Second);
        await EventuallyAsync(
            async () => await ScalarAsync<bool>(second, "SELECT pg_is_in_recovery();")
                && await ScalarAsync<long>(first, "SELECT count(*) FROM pg_stat_replication WHERE state = 'streaming';") == 1,
            StepGuard,
            "the second server follows the first");

        var clock = Stopwatch.StartNew();
        await using var store = await Replica.StartAsync("store", fixture.PostgreSqlPair.First);
        await using var transport = await Replica.StartAsync("transport", fixture.PostgreSqlPair.First);
        await using var channel = await Replica.StartAsync("channel", fixture.PostgreSqlPair.First);
        Replica[] replicas = [store, transport, channel];
        try
        {
            await EventuallyAsync(async () =>
            {
                foreach (var replica in replicas)
                {
                    if (await replica.EndedAsync(first) < 3)
                        return false;
                }

                return true;
            }, StepGuard, "all hosts work before anything happens");
            Log("all hosts work");

            // Each server can run a command as its own user, and that is the user of the other one too.
            await RunAsync(second, "pg_ctl -D /tmp/first -m fast -w stop");
            Assert.True(await ScalarAsync<bool>(second, "SELECT pg_promote(true, 30);"), "the standby was not promoted");
            Log("the first server is down, the second one is the primary");

            // The former primary knows nothing of what happens from now on, like one that still has to catch up.
            await RunAsync(second, "touch /tmp/first/standby.signal && pg_ctl -D /tmp/first -l /tmp/first.log -w start");
            await EventuallyAsync(async () => await ScalarAsync<bool>(first, "SELECT pg_is_in_recovery();"), StepGuard, "the former primary answers reads again");
            foreach (var replica in replicas)
            {
                await EventuallyAsync(
                    async () => await ScalarAsync<long>(first, $"SELECT count(*) FROM pg_stat_activity WHERE application_name = '{replica.Name}';") > 0,
                    StepGuard,
                    $"the host '{replica.Name}' is connected to the former primary");
            }

            foreach (var replica in replicas)
                replica.MoveTo(fixture.PostgreSqlPair.Second);
            var moved = clock.Elapsed;
            Log("the address leads to the new primary");

            await EventuallyAsync(
                () => Task.FromResult(replicas.All(static replica => replica.AcceptedSinceTheMove >= RunsAfterwards)),
                RecoveryGuard,
                "every host accepts runs again",
                () => string.Join("; ", replicas.Select(static replica => $"{replica.Name}: {replica.AcceptedSinceTheMove}")));
            foreach (var replica in replicas)
                await replica.StopStartingAsync();
            Log($"every host has accepted runs, {(clock.Elapsed - moved).TotalSeconds:0.0} s after the address moved");

            var open = new Dictionary<string, string[]>();
            await EventuallyAsync(async () =>
            {
                foreach (var replica in replicas)
                    open[replica.Name] = await replica.NotEndedAsync(second);
                return open.Values.All(static runs => runs.Length == 0);
            }, RecoveryGuard, "every accepted run ends", () => string.Join("; ", open.Select(static runs => $"{runs.Key}: {runs.Value.Length} open ({string.Join(", ", runs.Value.Take(5))})")));
            Log($"every accepted run has ended, {(clock.Elapsed - moved).TotalSeconds:0.0} s after the address moved: "
                + string.Join(", ", replicas.Select(static replica => $"{replica.Name} {replica.Accepted}")));
        }
        finally
        {
            foreach (var replica in replicas)
            {
                await replica.StopStartingAsync();
                output.WriteLine($"--- {replica.Name}{Environment.NewLine}{replica.Diagnostics.Report()}");
            }
        }

        void Log(string what) => output.WriteLine($"{clock.Elapsed.TotalSeconds,5:0.0} s: {what}");
    }

    /// <summary>A server of the pair itself, past the address that moves.</summary>
    private static NpgsqlDataSource Server(Uri address)
        => NpgsqlDataSource.Create(new NpgsqlConnectionStringBuilder
        {
            Host = address.Host,
            Port = address.Port,
            Username = "postgres",
            Database = "postgres",
            Pooling = false,
            Timeout = 5
        }.ConnectionString);

    private static async Task<T> ScalarAsync<T>(NpgsqlDataSource server, string sql)
    {
        await using var command = server.CreateCommand(sql);
        return (T)(await command.ExecuteScalarAsync())!;
    }

    /// <summary>Runs a command in the container of the pair, as the user of <paramref name="server"/>. Fails when the command does.</summary>
    private static async Task RunAsync(NpgsqlDataSource server, string command)
    {
        await using var copy = server.CreateCommand($"COPY (SELECT 1) TO PROGRAM 'cat > /dev/null && {command}';");
        copy.CommandTimeout = (int)StepGuard.TotalSeconds;
        await copy.ExecuteNonQueryAsync();
    }

    private static async Task EventuallyAsync(Func<Task<bool>> condition, TimeSpan guard, string what, Func<string>? state = null)
    {
        var started = Stopwatch.GetTimestamp();
        Exception? last = null;
        while (Stopwatch.GetElapsedTime(started) < guard)
        {
            try
            {
                if (await condition())
                    return;
                last = null;
            }
            catch (Exception ex) when (ex is NpgsqlException or TimeoutException)
            {
                last = ex; // the server is not there at the moment
            }

            await Task.Delay(100);
        }

        Assert.Fail($"{guard.TotalSeconds:0} s have passed, and it is not true that {what}. {state?.Invoke()} {last?.Message}");
    }

    public sealed class FailoverAnswer : IAsyncResponsePayload
    {
        public RecoveryAction OnRecovery() => RecoveryAction.Resume;
    }

    /// <summary>Asks for an answer and waits for it for an hour, so an answer that gets lost leaves a run that does not end.</summary>
    internal sealed class FailoverFlow(Remote remote) : IDurableFlow<int>
    {
        public async Task ExecuteAsync(IDurableFlowContext flow, int input)
        {
            await flow.StepAsync("prepare", () => Task.CompletedTask);
            await flow.AwaitStepAsync<FailoverAnswer>("ask", remote.AskAsync, timeout: TimeSpan.FromHours(1));
            await flow.StepAsync("finish", () => Task.CompletedTask);
        }
    }

    /// <summary>
    /// The system that the flow asks. It takes every request, answers at once, and repeats an answer that was
    /// refused, as a queue in front of the publisher does. The request itself never fails: one that does while
    /// the ledger cannot be written either is only sent again when the time of its step is up.
    /// </summary>
    internal sealed class Remote(IAsyncResponsePublisher publisher, IHostApplicationLifetime lifetime)
    {
        public Task AskAsync(string correlationId)
        {
            // Not in the context of the flow: another process would not be in it either.
            using (ExecutionContext.SuppressFlow())
                _ = Task.Run(() => AnswerAsync(correlationId));
            return Task.CompletedTask;
        }

        private async Task AnswerAsync(string correlationId)
        {
            while (!lifetime.ApplicationStopping.IsCancellationRequested)
            {
                try
                {
                    await publisher.SetResponse(new FailoverAnswer(), correlationId);
                    return;
                }
                catch (Exception)
                {
                    await Task.Delay(TimeSpan.FromMilliseconds(200));
                }
            }
        }
    }

    /// <summary>One host with a pool and an address of its own, and somebody who starts five runs a second on it.</summary>
    private sealed class Replica : IAsyncDisposable
    {
        private readonly ConcurrentDictionary<string, bool> _accepted = new(StringComparer.Ordinal);
        private readonly CancellationTokenSource _stopStarting = new();
        private readonly string _schema;
        private readonly FaultProxy _address;
        private readonly NpgsqlDataSource _pool;
        private readonly IHost _host;
        private Task _starting = Task.CompletedTask;
        private volatile bool _moved;

        private Replica(string name, Uri server)
        {
            Name = name;
            _schema = $"failover_{name}";
            _address = new FaultProxy(server.Host, server.Port);
            _pool = NpgsqlDataSource.Create(new NpgsqlConnectionStringBuilder
            {
                Host = _address.Host,
                Port = _address.Port,
                Username = "postgres",
                Database = "postgres",
                ApplicationName = name,
                MaxPoolSize = 20,
                Timeout = 5,
                NoResetOnClose = true // as docs/postgresql.md recommends for a pool that the packages share
            }.ConnectionString);
            _host = Build();
        }

        public string Name { get; }

        public MatrixDiagnostics Diagnostics { get; } = new();

        /// <summary>Runs whose start call returned.</summary>
        public int Accepted => _accepted.Count;

        /// <summary>Of those, the ones started after the address had moved.</summary>
        public int AcceptedSinceTheMove => _accepted.Values.Count(static sinceTheMove => sinceTheMove);

        public static async Task<Replica> StartAsync(string name, Uri server)
        {
            var replica = new Replica(name, server);
            try
            {
                await replica._host.StartAsync();
            }
            catch
            {
                await replica.DisposeAsync();
                throw;
            }

            replica._starting = replica.StartRunsAsync();
            return replica;
        }

        public void MoveTo(Uri server)
        {
            _address.MoveTo(server.Host, server.Port);
            _moved = true;
        }

        public async Task<int> EndedAsync(NpgsqlDataSource server)
            => (await StatesAsync(server)).Values.Count(static status => status == FlowRunStatus.Succeeded);

        /// <summary>The accepted runs that <paramref name="server"/> does not know as ended, each with what it knows.</summary>
        public async Task<string[]> NotEndedAsync(NpgsqlDataSource server)
        {
            var states = await StatesAsync(server);
            return
            [
                .. _accepted.Keys
                    .Where(run => !states.TryGetValue(run, out var status) || status != FlowRunStatus.Succeeded)
                    .Order(StringComparer.Ordinal)
                    .Select(run => $"{run} {(states.TryGetValue(run, out var status) ? status.ToString() : "has no ledger")}")
            ];
        }

        public async Task StopStartingAsync()
        {
            await _stopStarting.CancelAsync();
            await _starting;
        }

        private async Task StartRunsAsync()
        {
            var flows = _host.Services.GetRequiredService<IDurableFlows>();
            for (var number = 1; !_stopStarting.IsCancellationRequested; number++)
            {
                var run = $"{Name}-{number:0000}";
                var sinceTheMove = _moved;
                try
                {
                    await flows.StartAsync<FailoverFlow, int>(number, run);
                    _accepted[run] = sinceTheMove;
                }
                catch (Exception)
                {
                    // Refused while there is no primary to write to. Whoever started the run knows it.
                }

                await Task.Delay(TimeSpan.FromMilliseconds(200), _stopStarting.Token).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
            }
        }

        private async Task<Dictionary<string, FlowRunStatus>> StatesAsync(NpgsqlDataSource server)
        {
            var states = new Dictionary<string, FlowRunStatus>(StringComparer.Ordinal);
            await using var command = server.CreateCommand($"SELECT flow_id, state_json FROM \"{_schema}\".\"asyncresponse_flow_state\";");
            await using var reader = await command.ExecuteReaderAsync();
            while (await reader.ReadAsync())
                states[reader.GetString(0)] = JsonSerializer.Deserialize<FlowState>(reader.GetString(1))!.Status;
            return states;
        }

        private IHost Build()
        {
            var builder = Host.CreateEmptyApplicationBuilder(new HostApplicationBuilderSettings());
            builder.Logging.SetMinimumLevel(LogLevel.Warning).AddProvider(new MatrixLoggerProvider(Diagnostics));
            builder.Services.AddSingleton(_pool).AddSingleton<Remote>();
            var asyncResponse = builder.Services.AddAsyncResponse();
            if (Name == "channel")
            {
                asyncResponse.WithPostgreSqlChannel(options =>
                {
                    options.SchemaName = _schema;
                    options.NotificationChannel = $"{_schema}_answers";
                });
            }
            else
            {
                asyncResponse.WithInMemoryChannel();
            }

            // A job may fail as often as it has to while there is no primary. How many attempts an outage may
            // cost is a matter of the options, and not of this test.
            const int manyAttempts = 10_000;
            if (Name == "store")
            {
                asyncResponse.WithInMemoryTransport(options =>
                {
                    options.WorkerCount = 4;
                    options.MaxDeliveryAttempts = manyAttempts;
                    options.RetryBaseDelay = TimeSpan.FromMilliseconds(50);
                    options.RetryMaxDelay = TimeSpan.FromSeconds(1);
                });
            }
            else
            {
                asyncResponse.WithPostgreSqlTransport(options =>
                {
                    options.SchemaName = _schema;
                    options.NotificationChannel = $"{_schema}_jobs";
                    options.LockTimeout = TimeSpan.FromSeconds(10);
                    options.WorkerSubscriber.MaxDeliveryAttempts = manyAttempts;
                    options.WorkerSubscriber.RedeliveryDelay = TimeSpan.FromMilliseconds(500);
                });
            }

            asyncResponse.WithPostgreSqlDurableFlows(options =>
            {
                options.SchemaName = _schema;
                options.ExecutionLeaseDuration = TimeSpan.FromSeconds(10);
                options.ExecutionLeaseRenewInterval = TimeSpan.FromSeconds(3);
            });
            asyncResponse.WithDurableFlow<FailoverFlow, int>();
            return builder.Build();
        }

        public async ValueTask DisposeAsync()
        {
            await StopStartingAsync();
            using (var budget = new CancellationTokenSource(TimeSpan.FromSeconds(10)))
            {
                try
                {
                    await _host.StopAsync(budget.Token);
                }
                catch (OperationCanceledException)
                {
                    // What the test had to show is settled by now.
                }
            }

            if (_host is IAsyncDisposable disposable)
                await disposable.DisposeAsync();
            else
                _host.Dispose();
            await _pool.DisposeAsync();
            await _address.DisposeAsync();
            _stopStarting.Dispose();
        }
    }
}
