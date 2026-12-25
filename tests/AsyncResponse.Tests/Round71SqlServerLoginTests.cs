using System.Diagnostics;
using System.Reflection;
using AsyncResponse.DurableFlows.SqlServer;
using AsyncResponse.Transports.SqlServer;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Options;
using Xunit;
using TdsServer = AsyncResponse.Tests.DbChannelCoverageGapSqlServer;

namespace AsyncResponse.Tests;

/// <summary>
/// How the SQL Server flow store and transport log in. A lock-out policy counts every login with a wrong password, against
/// the hosts that have the right one by then as well, so a refused login is not tried at every call. A server that is back
/// after an outage is found at once: a run's lease and a claimed job do not wait for a minute.
/// </summary>
public sealed class Round71SqlServerLoginTests
{
    private const int LoginFailed = 18456;

    /// <summary>How long SqlClient's pool leaves a server alone after the first login that has failed; longer after each further one.</summary>
    private static readonly TimeSpan FirstPause = TimeSpan.FromSeconds(5);

    public static TheoryData<string> Packages => ["flow store", "transport"];

    /// <summary>The password has been changed and this host still has the old one.</summary>
    [Theory]
    [MemberData(nameof(Packages))]
    public async Task ALoginThatTheServerRefuses_IsNotTriedAtEveryCall(string package)
    {
        await using var rig = new Rig(package) { Refuses = true };
        var started = Stopwatch.GetTimestamp();

        for (var i = 0; i < 20; i++)
            Assert.Equal(LoginFailed, (await Assert.ThrowsAsync<SqlException>(rig.CallAsync)).Number);

        Assert.InRange(rig.Logins, 1, 1 + PausesSince(started));
    }

    /// <summary>
    /// A changed password ends no session. Those in the pool go on serving while new ones are refused, so nobody may be turned
    /// away on the strength of a refusal alone.
    /// </summary>
    [Theory]
    [MemberData(nameof(Packages))]
    public async Task WhileLoginsAreRefused_TheSessionsInThePoolGoOnServing(string package)
    {
        await using var rig = new Rig(package);
        await rig.CallAsync();
        rig.Refuses = true;

        var release = rig.HoldTheNextCall(out var isHeld);
        var held = rig.CallAsync();
        await isHeld.WaitAsync(Rig.HangGuard);
        Assert.Equal(LoginFailed, (await Assert.ThrowsAsync<SqlException>(rig.CallAsync)).Number); // needs a second session
        release();
        await held;

        for (var i = 0; i < 5; i++)
            await rig.CallAsync();
    }

    /// <summary>
    /// After an outage the pool goes on with the same error for five seconds at first, and for up to a minute later. Nor does
    /// the application's pool have to wait, which may be named by the very same string.
    /// </summary>
    [Theory]
    [MemberData(nameof(Packages))]
    public async Task AServerThatIsBack_IsFoundByTheNextCall(string package)
    {
        await using var rig = new Rig(package);
        rig.Address.CloseNext = 1_000;
        await Assert.ThrowsAnyAsync<Exception>(rig.CallAsync);
        rig.Address.CloseNext = 0;

        await rig.CallAsync();

        await using var applications = new SqlConnection(rig.ConnectionString);
        await applications.OpenAsync();
    }

    /// <summary>
    /// A server that comes back with other logins, as the new primary of a failover does that nobody has given them to. The pool
    /// still has the error of the outage, which it would have the server asked about at every call.
    /// </summary>
    [Theory]
    [MemberData(nameof(Packages))]
    public async Task ALoginThatIsRefusedAfterAnOutage_IsNotTriedAtEveryCallEither(string package)
    {
        await using var rig = new Rig(package);
        rig.Address.CloseNext = 1_000;
        await Assert.ThrowsAnyAsync<Exception>(rig.CallAsync);
        rig.Address.CloseNext = 0;
        rig.Refuses = true;
        var started = Stopwatch.GetTimestamp();

        for (var i = 0; i < 20; i++)
            Assert.Equal(LoginFailed, (await Assert.ThrowsAsync<SqlException>(rig.CallAsync)).Number);

        // One finds out, and one more has the pool remember it.
        Assert.InRange(rig.Logins, 1, 2 + PausesSince(started));
    }

    /// <summary>
    /// SqlClient tells pools apart by the text of the connection string, and keeps <c>Min Pool Size</c> sessions open in each. That
    /// many were meant for the application's pool, not for one more of each package. A string that decides about the pause
    /// itself is used as it is, and with it the application's pool.
    /// </summary>
    [Theory]
    [InlineData("flow store", "", true)]
    [InlineData("flow store", "Pool Blocking Period=Auto;", true)] // the driver's default, and no decision
    [InlineData("flow store", "Pool Blocking Period=AlwaysBlock;", false)]
    [InlineData("flow store", "Pool Blocking Period=NeverBlock;", false)]
    [InlineData("flow store", "Pooling=false;", false)]
    [InlineData("transport", "", true)]
    [InlineData("transport", "Pool Blocking Period=Auto;", true)]
    [InlineData("transport", "Pool Blocking Period=AlwaysBlock;", false)]
    [InlineData("transport", "Pool Blocking Period=NeverBlock;", false)]
    [InlineData("transport", "Pooling=false;", false)]
    public void ThePoolsOfAPackage_AreItsOwn_AndStartEmpty(string package, string setting, bool hasItsOwn)
    {
        var applications = $"Server=db;Database=d;User Id=u;Password=p;Min Pool Size=5;Max Pool Size=70;{setting}";

        var pools = PoolsOf(Create(package, applications));

        if (!hasItsOwn)
        {
            Assert.Equal([applications], pools);
            return;
        }

        Assert.DoesNotContain(applications, pools);
        Assert.All(pools.Select(static pool => new SqlConnectionStringBuilder(pool)), static pool =>
        {
            Assert.Equal((0, 70, "p"), (pool.MinPoolSize, pool.MaxPoolSize, pool.Password));
        });
    }

    /// <summary>
    /// What counts as a refused login. A database that cannot be opened yet is reported as a failed login as well, behind an
    /// error of its own, and is a reason to go on asking.
    /// </summary>
    [Theory]
    [InlineData(true, 18456)]
    [InlineData(true, 18452)]
    [InlineData(true, 18470)]
    [InlineData(true, 18486)]
    [InlineData(true, 18487)]
    [InlineData(true, 18488)]
    [InlineData(false, 4060, 18456)]
    [InlineData(false, 18401)] // in script upgrade mode
    [InlineData(false, 10061)]
    [InlineData(false, 53)]
    public void ARefusedLogin_IsToldFromAServerThatIsAway(bool isRefused, params int[] numbers)
    {
        foreach (var anchor in new[] { typeof(SqlServerFlowStateStore), typeof(SqlServerTransportStore) })
        {
            var failure = RelationalSharedHelperTests.SqlExceptionWith(numbers[0], errorClass: 14);
            foreach (var number in numbers.Skip(1))
            {
                typeof(SqlErrorCollection).GetMethod("Add", BindingFlags.Instance | BindingFlags.NonPublic, [typeof(SqlError)])!
                    .Invoke(failure.Errors, [RelationalSharedHelperTests.SqlExceptionWith(number, errorClass: 14).Errors[0]]);
            }

            var isRefusedLogin = anchor.Assembly.GetType("AsyncResponse.Internal.SqlServerConnections", throwOnError: true)!
                .GetMethod("IsRefusedLogin", BindingFlags.Static | BindingFlags.NonPublic)!;
            Assert.Equal(isRefused, isRefusedLogin.Invoke(null, [failure]));
        }
    }

    private static int PausesSince(long started) => (int)(Stopwatch.GetElapsedTime(started) / FirstPause);

    private static object Create(string package, string connectionString) => package == "flow store"
        ? new SqlServerFlowStateStore(Options.Create(new SqlServerDurableFlowOptions { ConnectionString = connectionString, AutoCreateSchema = false }))
        : new SqlServerTransportStore(Options.Create(new SqlServerAsyncResponseTransportOptions { ConnectionString = connectionString }));

    /// <summary>The connection strings a store opens by itself.</summary>
    private static string[] PoolsOf(object store)
    {
        var connections = store.GetType().GetField("_connections", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(store)!;
        return (string[])connections.GetType().GetProperty("Pools")!.GetValue(connections)!;
    }

    /// <summary>One of the two packages on a scripted server behind an address of its own, with pools that no other test shares.</summary>
    private sealed class Rig : IAsyncDisposable
    {
        internal static readonly TimeSpan HangGuard = TimeSpan.FromSeconds(30);

        private readonly TdsServer _server = new();
        private readonly object _store;
        private int _logins;
        private volatile bool _refuses;
        private Func<Task>? _hold;

        public Rig(string package)
        {
            _server.Admit = () =>
            {
                Interlocked.Increment(ref _logins);
                return Task.FromResult(!_refuses);
            };
            _server.Respond = async statement =>
            {
                if (Interlocked.Exchange(ref _hold, null) is { } hold)
                    await hold();
                return Answer(statement);
            };
            Address = new Round70MovingAddress(_server.Port);
            ConnectionString = new SqlConnectionStringBuilder(_server.ConnectionString())
            {
                DataSource = $"127.0.0.1,{Address.Port}",
                Pooling = true,
                ApplicationName = $"r71-login-{Guid.NewGuid():N}"
            }.ConnectionString;
            _store = Create(package, ConnectionString);
            DbQueueRig.Prelatch(_store);
        }

        public Round70MovingAddress Address { get; }

        public string ConnectionString { get; }

        public bool Refuses
        {
            set => _refuses = value;
        }

        /// <summary>How many logins have reached the server.</summary>
        public int Logins => Volatile.Read(ref _logins);

        /// <summary>One statement on a connection of the store's.</summary>
        public Task CallAsync() => (_store switch
        {
            SqlServerFlowStateStore flows => (Task)flows.LoadAsync("run"),
            SqlServerTransportStore transport => transport.TryClaimAsync("worker", TimeSpan.FromSeconds(30), CancellationToken.None),
            _ => throw new InvalidOperationException()
        }).WaitAsync(HangGuard);

        /// <summary>Has the next statement wait for its answer until the result is called.</summary>
        public Action HoldTheNextCall(out Task isHeld)
        {
            var (reached, released) = (new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously), new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously));
            Volatile.Write(ref _hold, () =>
            {
                reached.TrySetResult();
                return released.Task;
            });
            isHeld = reached.Task;
            return () => released.TrySetResult();
        }

        /// <summary>There is no such run and no job, on a server that may say so.</summary>
        private static TdsServer.Reply Answer(TdsServer.Statement statement)
        {
            if (statement.Contains("WITH next AS"))
                return DbClaimReply.SqlServer(statement, null);

            List<TdsServer.Result> results =
            [
                statement.Contains("SELECT state_json, revision")
                    ? new([("state_json", TdsServer.Type.NVarCharMax), ("revision", TdsServer.Type.BigInt)], [], 0)
                    : new([], [], 0)
            ];
            if (statement.Contains("Updateability"))
                results.Add(new([("", TdsServer.Type.Bit)], [[false]], 1));
            return new(TdsServer.ReplyKind.Results) { Results = results };
        }

        public async ValueTask DisposeAsync()
        {
            foreach (var pool in PoolsOf(_store).Append(ConnectionString))
            {
                using var named = new SqlConnection(pool);
                SqlConnection.ClearPool(named);
            }

            (_store as IDisposable)?.Dispose();
            await Address.DisposeAsync();
            await _server.DisposeAsync();
        }
    }
}
