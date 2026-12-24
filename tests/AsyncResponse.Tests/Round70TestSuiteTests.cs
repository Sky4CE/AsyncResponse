using AsyncResponse.Conformance;
using AsyncResponse.Transports.AzureServiceBus;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using MongoDB.Driver;
using Npgsql;
using System.Collections.Concurrent;
using System.Net;
using System.Net.Sockets;
using System.Text;
using Xunit;

namespace AsyncResponse.Tests;

/// <summary>
/// The machinery of the shared test suites that the facts about dead hosts, failovers, deploys and schedules
/// stand on. A mistake in it would only show against real servers, or not at all.
/// </summary>
public sealed class Round70TestSuiteTests
{
    private static readonly TimeSpan HangGuard = TimeSpan.FromSeconds(30);

    [Fact]
    public async Task AnAddressThatMoves_LeadsNewConnectionsToTheOtherServer_AndLeavesOpenOnesWhereTheyAre()
    {
        await using var former = new NamedServer("former");
        await using var next = new NamedServer("next");
        await using var address = new FaultProxy("127.0.0.1", former.Port);
        using var before = await ConnectAsync(address);
        Assert.Equal("former", await AskAsync(before));

        address.MoveTo("127.0.0.1", next.Port);

        using var after = await ConnectAsync(address);
        Assert.Equal("next", await AskAsync(after));
        Assert.Equal("former", await AskAsync(before));
    }

    [Theory]
    [InlineData(MatrixTransport.Redis, "localhost:6379,password=secret,ssl=true")]
    [InlineData(MatrixTransport.Nats, "nats://localhost:4222")]
    [InlineData(MatrixTransport.RabbitMq, "amqp://guest:guest@localhost:5672/")]
    [InlineData(MatrixTransport.Sqs, "http://localhost:4566")]
    [InlineData(MatrixTransport.PostgreSql, "Host=localhost;Port=5432;Username=postgres;Password=secret;Database=asyncresponse;Maximum Pool Size=40")]
    [InlineData(MatrixTransport.SqlServer, "Server=localhost,1433;User ID=sa;Password=secret;Database=asyncresponse;TrustServerCertificate=True;Max Pool Size=40")]
    [InlineData(MatrixTransport.MongoDb, "mongodb://localhost:27017/?directConnection=true")]
    [InlineData(MatrixTransport.AzureServiceBus, "Endpoint=sb://localhost:5672;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;")]
    public async Task ALineToAServer_ChangesNothingButItsAddress(MatrixTransport transport, string connectionString)
    {
        await using var line = BackendLine.To(transport, With(transport, connectionString));
        MatrixBackends? seen = null;
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => line.ConnectAsync(backends =>
        {
            seen = backends;
            return Task.FromCanceled<MatrixHarness>(new CancellationToken(canceled: true));
        }));

        // The port is the relay's, whichever that is, and is put back for the comparison.
        var (host, port, others) = Parse(transport, Of(transport, seen!)!);
        var expected = Parse(transport, connectionString);
        Assert.Equal("localhost", host);
        Assert.NotEqual(expected.Port, port);
        Assert.Equal(expected.Others, others);
    }

    [Fact]
    public async Task HostsThatShareTheirNames_ShareOneServiceBusQueuePair_UntilTheLastOneIsGone()
    {
        var cell = new MatrixCell(MatrixChannel.InMemory, MatrixTransport.AzureServiceBus, MatrixStore.InMemory);
        var shared = new MatrixNames(cell);
        var others = new MatrixNames(cell);
        var holder = AzureServiceBusQueuePool.Lease(shared);
        Assert.Equal(holder, AzureServiceBusQueuePool.Lease(shared));

        // The pool has a single pair, so whoever comes next waits for it.
        var bothGone = false;
        var next = Task.Run(() =>
        {
            AzureServiceBusQueuePool.Lease(others);
            return Volatile.Read(ref bothGone);
        });
        AzureServiceBusQueuePool.Release(shared);
        Volatile.Write(ref bothGone, true);
        AzureServiceBusQueuePool.Release(shared);

        Assert.True(await next.WaitAsync(HangGuard), "the pair was given away while a host was still using it");
        AzureServiceBusQueuePool.Release(others);
    }

    [Fact]
    public async Task AHostWithALifetime_AnnouncesItsStop_BeforeItStopsAnything()
    {
        var harness = await MatrixHarness.CreateAsync(
            new MatrixCell(MatrixChannel.InMemory, MatrixTransport.InMemory, MatrixStore.InMemory),
            new MatrixBackends(),
            services => services.AddSingleton<HearsOfTheStop>().AddHostedService(provider => provider.GetRequiredService<HearsOfTheStop>()),
            withLifetime: true);
        var service = harness.Provider.GetRequiredService<HearsOfTheStop>();
        Assert.False(service.Lifetime.ApplicationStopping.IsCancellationRequested);

        await harness.DisposeAsync();

        Assert.True(service.HadHeardWhenItWasStopped);
    }

    /// <summary>
    /// What the fact about the order of answers stands on, since it needs a server: a transport that works on the
    /// answers of one wait side by side does not get them through in order.
    /// </summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task AnUnevenIngress_TellsATransportThatKeepsTheOrderOfOneWait_FromOneThatDoesNot(bool keepsOrder)
    {
        var handedOver = new ConcurrentQueue<string>();
        var ingress = new UnevenIngress(new RecordingIngress(handedOver));
        var slots = new DeliverySlots(16, 0);
        string[] sent = [.. Enumerable.Range(1, 10).Select(number => $"{number}")];
        foreach (var answer in sent)
        {
            await slots.RunAsync(
                async () =>
                {
                    await DeliverySlot.TakeTurnAsync();
                    await ingress.HandleResponseMessageAsync(answer, correlationId: null);
                },
                keepsOrder ? "the wait" : null);
        }

        await slots.WhenAllEndedAsync().WaitAsync(HangGuard);
        Assert.Equal(sent.Order(), handedOver.Order());
        Assert.Equal(keepsOrder, sent.SequenceEqual(handedOver));
    }

    /// <summary>
    /// The container batches run this on the other stores that several hosts can share. The in-memory store
    /// belongs to one host.
    /// </summary>
    [Fact]
    public Task AScheduledOccurrence_RunsOnce_OnSqlite()
        => MatrixScenarios.AScheduledOccurrenceRunsOnceAsync(MatrixStore.Sqlite, new MatrixBackends());

    private static MatrixBackends With(MatrixTransport transport, string connectionString) => transport switch
    {
        MatrixTransport.Redis => new MatrixBackends { Redis = connectionString },
        MatrixTransport.Nats => new MatrixBackends { Nats = connectionString },
        MatrixTransport.RabbitMq => new MatrixBackends { RabbitMq = connectionString },
        MatrixTransport.Sqs => new MatrixBackends { LocalStack = connectionString },
        MatrixTransport.PostgreSql => new MatrixBackends { PostgreSql = connectionString },
        MatrixTransport.SqlServer => new MatrixBackends { SqlServer = connectionString },
        MatrixTransport.MongoDb => new MatrixBackends { MongoDb = connectionString },
        MatrixTransport.AzureServiceBus => new MatrixBackends { AzureServiceBus = connectionString },
        _ => throw new ArgumentOutOfRangeException(nameof(transport), transport, null)
    };

    private static string? Of(MatrixTransport transport, MatrixBackends backends) => transport switch
    {
        MatrixTransport.Redis => backends.Redis,
        MatrixTransport.Nats => backends.Nats,
        MatrixTransport.RabbitMq => backends.RabbitMq,
        MatrixTransport.Sqs => backends.LocalStack,
        MatrixTransport.PostgreSql => backends.PostgreSql,
        MatrixTransport.SqlServer => backends.SqlServer,
        MatrixTransport.MongoDb => backends.MongoDb,
        MatrixTransport.AzureServiceBus => backends.AzureServiceBus,
        _ => throw new ArgumentOutOfRangeException(nameof(transport), transport, null)
    };

    /// <summary>Reads a connection string with the client's own parser: its host, its port, and everything else.</summary>
    private static (string Host, int Port, string Others) Parse(MatrixTransport transport, string connectionString)
    {
        switch (transport)
        {
            case MatrixTransport.Redis:
            {
                var redis = StackExchange.Redis.ConfigurationOptions.Parse(connectionString);
                var address = Assert.IsType<DnsEndPoint>(Assert.Single(redis.EndPoints));
                return (address.Host, address.Port, $"{redis.Password} {redis.Ssl}");
            }

            case MatrixTransport.PostgreSql:
            {
                var postgreSql = new NpgsqlConnectionStringBuilder(connectionString);
                return (postgreSql.Host!, postgreSql.Port, $"{postgreSql.Username} {postgreSql.Password} {postgreSql.Database} {postgreSql.MaxPoolSize}");
            }

            case MatrixTransport.SqlServer:
            {
                var sqlServer = new SqlConnectionStringBuilder(connectionString);
                var address = sqlServer.DataSource.Split(',');
                return (address[0], int.Parse(address[1]), $"{sqlServer.UserID} {sqlServer.Password} {sqlServer.InitialCatalog} {sqlServer.TrustServerCertificate} {sqlServer.MaxPoolSize}");
            }

            case MatrixTransport.MongoDb:
            {
                var mongoDb = new MongoUrl(connectionString);
                return (mongoDb.Server.Host, mongoDb.Server.Port, $"{mongoDb.DirectConnection}");
            }

            case MatrixTransport.AzureServiceBus:
            {
                var serviceBus = Azure.Messaging.ServiceBus.ServiceBusConnectionStringProperties.Parse(connectionString);
                return (serviceBus.Endpoint.Host, serviceBus.Endpoint.Port, $"{serviceBus.SharedAccessKeyName} {serviceBus.SharedAccessKey} {connectionString.Contains("UseDevelopmentEmulator=true", StringComparison.Ordinal)}");
            }

            default:
            {
                var address = new Uri(connectionString);
                return (address.Host, address.Port, $"{address.Scheme} {address.UserInfo} {address.AbsolutePath}");
            }
        }
    }

    private static async Task<TcpClient> ConnectAsync(FaultProxy address)
    {
        var client = new TcpClient();
        await client.ConnectAsync(address.Host, address.Port).WaitAsync(HangGuard);
        return client;
    }

    private static async Task<string> AskAsync(TcpClient client)
    {
        var stream = client.GetStream();
        await stream.WriteAsync("?"u8.ToArray()).AsTask().WaitAsync(HangGuard);
        var buffer = new byte[64];
        var read = await stream.ReadAsync(buffer).AsTask().WaitAsync(HangGuard);
        return Encoding.ASCII.GetString(buffer, 0, read);
    }

    /// <summary>Answers every request on every connection with its name.</summary>
    private sealed class NamedServer : IAsyncDisposable
    {
        private readonly TcpListener _listener = new(IPAddress.Loopback, 0);
        private readonly string _name;

        public NamedServer(string name)
        {
            _name = name;
            _listener.Start();
            _ = AcceptAsync();
        }

        public int Port => ((IPEndPoint)_listener.LocalEndpoint).Port;

        private async Task AcceptAsync()
        {
            try
            {
                while (true)
                    _ = ServeAsync(await _listener.AcceptTcpClientAsync());
            }
            catch (Exception ex) when (ex is SocketException or ObjectDisposedException)
            {
                // The test is over.
            }
        }

        private async Task ServeAsync(TcpClient client)
        {
            using (client)
            {
                try
                {
                    var stream = client.GetStream();
                    while (await stream.ReadAsync(new byte[64]) > 0)
                        await stream.WriteAsync(Encoding.ASCII.GetBytes(_name));
                }
                catch (IOException)
                {
                    // The other side is gone.
                }
            }
        }

        public ValueTask DisposeAsync()
        {
            _listener.Stop();
            return ValueTask.CompletedTask;
        }
    }

    private sealed class RecordingIngress(ConcurrentQueue<string> handedOver) : IAsyncResponseIngress
    {
        public Task HandleResponseMessageAsync(string messageJson, string? correlationId)
        {
            handedOver.Enqueue(messageJson);
            return Task.CompletedTask;
        }

        public Task HandleWorkerMessageAsync(string messageJson) => throw new NotSupportedException();
    }

    private sealed class HearsOfTheStop(IHostApplicationLifetime lifetime) : IHostedService
    {
        public IHostApplicationLifetime Lifetime => lifetime;

        public bool HadHeardWhenItWasStopped { get; private set; }

        public Task StartAsync(CancellationToken cancellationToken) => Task.CompletedTask;

        public Task StopAsync(CancellationToken cancellationToken)
        {
            HadHeardWhenItWasStopped = lifetime.ApplicationStopping.IsCancellationRequested;
            return Task.CompletedTask;
        }
    }
}
