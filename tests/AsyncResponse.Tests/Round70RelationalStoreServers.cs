using System.Collections.Concurrent;
using System.Globalization;
using System.Net;
using System.Net.Sockets;
using System.Text;

namespace AsyncResponse.Tests;

/// <summary>
/// One address that leads to one server after another, as a cluster endpoint or a DNS name does at a failover:
/// a new connection goes where <see cref="Target"/> points at that moment, an established one stays with its server.
/// </summary>
internal sealed class Round70MovingAddress : IAsyncDisposable
{
    private readonly TcpListener _listener = new(IPAddress.Loopback, 0);
    private readonly CancellationTokenSource _stop = new();
    private readonly ConcurrentQueue<int> _connections = new();
    private readonly TaskCompletionSource _stopped = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly Task _accepting;
    private int _target;
    private int _closeNext;
    private long _left = long.MaxValue;

    public Round70MovingAddress(int target)
    {
        _target = target;
        _listener.Start();
        Port = ((IPEndPoint)_listener.LocalEndpoint).Port;
        _accepting = AcceptAsync();
    }

    public int Port { get; }

    /// <summary>The port new connections are relayed to.</summary>
    public int Target
    {
        get => Volatile.Read(ref _target);
        set => Volatile.Write(ref _target, value);
    }

    /// <summary>How many of the next connections are closed as soon as they are accepted, as a proxy does whose server is away for a moment.</summary>
    public int CloseNext
    {
        get => Volatile.Read(ref _closeNext);
        set => Volatile.Write(ref _closeNext, value);
    }

    /// <summary>
    /// Whether <see cref="CloseNext"/> waits for the client's first bytes. One that is cut off while it still opens the connection may open
    /// another one by itself, as SqlClient does, and how many that makes depends on the machine.
    /// </summary>
    public bool ClosesOnceSpokenTo { get; set; }

    /// <summary>Where each connection so far was relayed to, in the order they came.</summary>
    public IReadOnlyList<int> Connections => _connections.ToArray();

    /// <summary>From now on only so many bytes of what the servers say get through; then every connection falls silent, until this is raised.</summary>
    public long LetThrough
    {
        set => Interlocked.Exchange(ref _left, value);
    }

    /// <summary>Completes when <see cref="LetThrough"/> is used up.</summary>
    public Task Stopped => _stopped.Task;

    private async Task AcceptAsync()
    {
        try
        {
            while (true)
            {
                var client = await _listener.AcceptTcpClientAsync(_stop.Token).ConfigureAwait(false);
                if (CloseNext > 0)
                {
                    Interlocked.Decrement(ref _closeNext);
                    _ = ResetAsync(client);
                    continue;
                }

                _ = RelayAsync(client);
            }
        }
        catch (Exception) when (_stop.IsCancellationRequested)
        {
        }
    }

    private async Task ResetAsync(TcpClient client)
    {
        try
        {
            if (ClosesOnceSpokenTo)
                await client.GetStream().ReadExactlyAsync(new byte[1], _stop.Token).ConfigureAwait(false);
        }
        catch (Exception)
        {
            // The client, or the test, has ended it first.
        }

        client.LingerState = new LingerOption(true, 0);
        client.Dispose();
    }

    private async Task RelayAsync(TcpClient client)
    {
        var target = Target;
        _connections.Enqueue(target);
        using (client)
        using (var server = new TcpClient())
        {
            try
            {
                client.NoDelay = server.NoDelay = true;
                await server.ConnectAsync(IPAddress.Loopback, target, _stop.Token).ConfigureAwait(false);
                await Task.WhenAny(
                    client.GetStream().CopyToAsync(server.GetStream(), _stop.Token),
                    FromServerAsync(server.GetStream(), client.GetStream())).ConfigureAwait(false);
            }
            catch (Exception ex) when (ex is IOException or SocketException or ObjectDisposedException or OperationCanceledException or InvalidOperationException)
            {
                // One side is gone, or the test is over.
            }
        }
    }

    private async Task FromServerAsync(NetworkStream server, NetworkStream client)
    {
        var buffer = new byte[16 * 1024];
        while (true)
        {
            var read = await server.ReadAsync(buffer, _stop.Token).ConfigureAwait(false);
            if (read == 0)
                return;

            Interlocked.Add(ref _left, -read);
            while (Interlocked.Read(ref _left) < 0)
            {
                _stopped.TrySetResult();
                await Task.Delay(10, _stop.Token).ConfigureAwait(false);
            }

            await client.WriteAsync(buffer.AsMemory(0, read), _stop.Token).ConfigureAwait(false);
        }
    }

    public async ValueTask DisposeAsync()
    {
        await _stop.CancelAsync();
        _listener.Stop();
        await _accepting;
    }
}

/// <summary>
/// A loopback server that speaks enough of MySQL's protocol for MySqlConnector to log in and to run statements in
/// the text protocol. Each statement goes to <see cref="Respond"/> as the client sent it, parameters filled in, and
/// is answered with a result set, a row count or an error.
/// </summary>
internal sealed class Round70MySqlServer : IAsyncDisposable
{
    private readonly TcpListener _listener = new(IPAddress.Loopback, 0);
    private readonly CancellationTokenSource _stop = new();
    private readonly ConcurrentQueue<Statement> _statements = new();
    private readonly Task _accepting;
    private int _sessions;

    public Round70MySqlServer()
    {
        _listener.Start();
        Port = ((IPEndPoint)_listener.LocalEndpoint).Port;
        _accepting = AcceptAsync();
    }

    public int Port { get; }

    /// <summary>How a statement is answered. Default: no row affected, no result set.</summary>
    public Func<Statement, Reply> Respond { get; set; } = static _ => Reply.Affected(0);

    /// <summary>Every statement received so far, the client's own (<c>commit</c>) among them.</summary>
    public IReadOnlyList<Statement> Statements => _statements.ToArray();

    public static string ConnectionString(int port, string more = "")
        => $"Server=127.0.0.1;Port={port.ToString(CultureInfo.InvariantCulture)};User ID=u;Password=;Database=d;SSL Mode=None;{more}";

    public sealed record Statement(int Session, string Sql)
    {
        public bool Contains(string fragment) => Sql.Contains(fragment, StringComparison.Ordinal);
    }

    public enum Type : byte
    {
        BigInt = 8,
        DateTime = 12,
        Text = 253
    }

    public sealed record Reply
    {
        public (string Name, Type Type)[]? Columns { get; private init; }
        public object?[][] Values { get; private init; } = [];
        public byte Rows { get; private init; }
        public ushort Number { get; private init; }
        public string SqlState { get; private init; } = "HY000";
        public string Message { get; private init; } = "";

        public static Reply Table((string Name, Type Type)[] columns, params object?[][] rows) => new() { Columns = columns, Values = rows };
        public static Reply Affected(byte rows) => new() { Rows = rows };
        public static Reply Error(ushort number, string sqlState, string message) => new() { Number = number, SqlState = sqlState, Message = message };
    }

    private async Task AcceptAsync()
    {
        try
        {
            while (true)
                _ = ServeAsync(await _listener.AcceptTcpClientAsync(_stop.Token).ConfigureAwait(false));
        }
        catch (Exception) when (_stop.IsCancellationRequested)
        {
        }
    }

    private async Task ServeAsync(TcpClient client)
    {
        var session = Interlocked.Increment(ref _sessions);
        using (client)
        {
            try
            {
                client.NoDelay = true;
                var stream = client.GetStream();
                await WriteAsync(stream, 0, Greeting(session)).ConfigureAwait(false);
                await ReadAsync(stream).ConfigureAwait(false); // the login, whatever it says
                await WriteAsync(stream, 2, Ok(0)).ConfigureAwait(false);
                while (true)
                {
                    var command = await ReadAsync(stream).ConfigureAwait(false);
                    if (command[0] == 0x01) // COM_QUIT
                        return;

                    if (command[0] != 0x03) // not COM_QUERY: the reset of a pooled session, a ping
                    {
                        await WriteAsync(stream, 1, Ok(0)).ConfigureAwait(false);
                        continue;
                    }

                    var statement = new Statement(session, Encoding.UTF8.GetString(command, 1, command.Length - 1));
                    _statements.Enqueue(statement);
                    await AnswerAsync(stream, Respond(statement)).ConfigureAwait(false);
                }
            }
            catch (Exception ex) when (ex is IOException or SocketException or ObjectDisposedException or OperationCanceledException or InvalidOperationException)
            {
                // The client is gone, or the test is over.
            }
        }
    }

    private async Task AnswerAsync(NetworkStream stream, Reply reply)
    {
        if (reply.Number != 0)
        {
            await WriteAsync(stream, 1, [0xff, (byte)reply.Number, (byte)(reply.Number >> 8), (byte)'#', .. Encoding.ASCII.GetBytes(reply.SqlState), .. Encoding.UTF8.GetBytes(reply.Message)]).ConfigureAwait(false);
            return;
        }

        if (reply.Columns is not { } columns)
        {
            await WriteAsync(stream, 1, Ok(reply.Rows)).ConfigureAwait(false);
            return;
        }

        byte sequence = 1;
        await WriteAsync(stream, sequence++, [(byte)columns.Length]).ConfigureAwait(false);
        foreach (var column in columns)
            await WriteAsync(stream, sequence++, Column(column.Name, column.Type)).ConfigureAwait(false);
        await WriteAsync(stream, sequence++, EndOfRows).ConfigureAwait(false);
        foreach (var row in reply.Values)
            await WriteAsync(stream, sequence++, [.. row.SelectMany(Value)]).ConfigureAwait(false);
        await WriteAsync(stream, sequence, EndOfRows).ConfigureAwait(false);
    }

    private static byte[] Value(object? value) => value switch
    {
        null => [0xfb],
        DateTime instant => Prefixed(instant.ToString("yyyy-MM-dd HH:mm:ss.ffffff", CultureInfo.InvariantCulture)),
        _ => Prefixed(Convert.ToString(value, CultureInfo.InvariantCulture)!)
    };

    // LongPassword, FoundRows, LongFlag, ConnectWithDatabase, Protocol41, Transactions, SecureConnection | MultiStatements, MultiResults, PluginAuth.
    private static byte[] Greeting(int session) =>
    [
        10, .. "8.0.40\0"u8, (byte)session, 0, 0, 0,
        .. "abcdefgh"u8, 0,
        0x0f, 0xa2, 45, 2, 0, 0x0b, 0x00, 21,
        0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
        .. "ijklmnopqrst\0"u8,
        .. "mysql_native_password\0"u8
    ];

    private static byte[] Ok(byte rows) => [0, rows, 0, 2, 0, 0, 0];

    private static readonly byte[] EndOfRows = [0xfe, 0, 0, 2, 0];

    private static byte[] Column(string name, Type type) =>
    [
        .. Prefixed("def"), .. Prefixed("d"), .. Prefixed("t"), .. Prefixed("t"), .. Prefixed(name), .. Prefixed(name),
        12, type is Type.Text ? (byte)45 : (byte)63, 0, 0xff, 0xff, 0xff, 0x7f, (byte)type, 0, 0, type is Type.DateTime ? (byte)6 : (byte)0, 0, 0
    ];

    private static byte[] Prefixed(string text)
    {
        var bytes = Encoding.UTF8.GetBytes(text);
        return bytes.Length < 251 ? [(byte)bytes.Length, .. bytes] : [0xfc, (byte)bytes.Length, (byte)(bytes.Length >> 8), .. bytes];
    }

    private async Task<byte[]> ReadAsync(NetworkStream stream)
    {
        var header = new byte[4];
        await stream.ReadExactlyAsync(header, _stop.Token).ConfigureAwait(false);
        var payload = new byte[header[0] | (header[1] << 8) | (header[2] << 16)];
        await stream.ReadExactlyAsync(payload, _stop.Token).ConfigureAwait(false);
        return payload;
    }

    private async Task WriteAsync(NetworkStream stream, byte sequence, byte[] payload)
        => await stream.WriteAsync((byte[])[(byte)payload.Length, (byte)(payload.Length >> 8), (byte)(payload.Length >> 16), sequence, .. payload], _stop.Token).ConfigureAwait(false);

    public async ValueTask DisposeAsync()
    {
        await _stop.CancelAsync();
        _listener.Stop();
        await _accepting;
    }
}
