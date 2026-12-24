using StackExchange.Redis;
using System.Collections.Concurrent;
using System.Globalization;
using System.Net;
using System.Net.Sockets;
using System.Text;

namespace AsyncResponse.Tests;

/// <summary>
/// A loopback server speaking just enough of the Redis protocol for StackExchange.Redis to connect, subscribe,
/// publish and count subscribers, so a unit test can put the real client into moments that no real server
/// produces on cue: a message handed over just before the <c>UNSUBSCRIBE</c> is looked at, or a command that is
/// answered late.
/// <para>
/// Like Redis, it handles the commands of one connection in their order, and what it sends on a connection keeps
/// its order too. <see cref="Before"/> runs when a command has arrived and before it takes effect. Messages and
/// names are plain ASCII.
/// </para>
/// </summary>
internal sealed class FakeRedisWireServer : IAsyncDisposable
{
    private readonly TcpListener _listener = new(IPAddress.Loopback, 0);
    private readonly CancellationTokenSource _stop = new();
    private readonly ConcurrentDictionary<Connection, byte> _connections = new();
    private readonly ConcurrentQueue<Command> _commands = new();
    private readonly Task _accepting;
    private int _ids;

    public FakeRedisWireServer()
    {
        _listener.Start();
        EndPoint = (IPEndPoint)_listener.LocalEndpoint;
        _accepting = AcceptAsync();
    }

    /// <summary>One command as it arrived, and the connection it arrived on.</summary>
    public sealed record Command(int Connection, IReadOnlyList<string> Words)
    {
        public bool Is(params string[] words)
            => Words.Count >= words.Length && words.Zip(Words).All(static pair => string.Equals(pair.First, pair.Second, StringComparison.OrdinalIgnoreCase));
    }

    public IPEndPoint EndPoint { get; }

    /// <summary>Awaited for every command before it takes effect.</summary>
    public Func<Command, Task>? Before { get; set; }

    /// <summary>Every command so far, in the order of arrival.</summary>
    public IReadOnlyList<Command> Commands => _commands.ToArray();

    /// <summary>Connects the real client.</summary>
    public Task<ConnectionMultiplexer> ConnectAsync(RedisProtocol protocol)
    {
        var options = new ConfigurationOptions
        {
            EndPoints = { EndPoint },
            Protocol = protocol,
            AbortOnConnectFail = false,
            ConnectTimeout = 20_000,
            AsyncTimeout = 20_000,
            SyncTimeout = 20_000,
            TieBreaker = "",
            ConfigurationChannel = ""
        };
        return ConnectionMultiplexer.ConnectAsync(options);
    }

    /// <summary>What a client is told that subscribes to nothing: how many connections are subscribed to the channel.</summary>
    public int CountSubscribers(string channel) => _connections.Keys.Count(connection => connection.Channels.ContainsKey(channel));

    /// <summary>A PUBLISH by somebody else: hands the message to every subscriber and returns how many there were.</summary>
    public int Publish(string channel, string message)
    {
        var received = 0;
        foreach (var connection in _connections.Keys)
        {
            if (!connection.Channels.ContainsKey(channel))
                continue;

            connection.Send(connection.Push("message", channel, message));
            received++;
        }

        return received;
    }

    private async Task AcceptAsync()
    {
        try
        {
            while (true)
            {
                var connection = new Connection(Interlocked.Increment(ref _ids), await _listener.AcceptTcpClientAsync(_stop.Token));
                _connections[connection] = 0;
                _ = ServeAsync(connection);
            }
        }
        catch (Exception) when (_stop.IsCancellationRequested)
        {
        }
    }

    private async Task ServeAsync(Connection connection)
    {
        try
        {
            while (await connection.ReadAsync(_stop.Token) is { } words)
            {
                var command = new Command(connection.Id, words);
                _commands.Enqueue(command);
                if (Before is { } before)
                    await before(command);
                connection.Send(Answer(connection, command));
            }
        }
        catch (Exception)
        {
            // The client has gone, or the test is over.
        }
        finally
        {
            _connections.TryRemove(connection, out _);
            connection.Dispose();
        }
    }

    private string Answer(Connection connection, Command command)
    {
        var words = command.Words;
        switch (words[0].ToUpperInvariant())
        {
            case "HELLO":
                connection.Resp3 = words.Count > 1 && words[1] == "3";
                return (connection.Resp3 ? "%7\r\n" : "*14\r\n")
                       + Bulk("server") + Bulk("redis") + Bulk("version") + Bulk("7.4.0") + Bulk("proto") + Number(connection.Resp3 ? 3 : 2)
                       + Bulk("id") + Number(connection.Id) + Bulk("mode") + Bulk("standalone") + Bulk("role") + Bulk("master")
                       + Bulk("modules") + "*0\r\n";
            case "PING":
                return !connection.Resp3 && !connection.Channels.IsEmpty ? "*2\r\n" + Bulk("pong") + Bulk("") : "+PONG\r\n";
            case "ECHO":
                return Bulk(words[1]);
            case "INFO":
                return Bulk("# Server\r\nredis_version:7.4.0\r\nredis_mode:standalone\r\n# Replication\r\nrole:master\r\nconnected_slaves:0\r\n");
            case "CONFIG":
                return connection.Resp3 ? "%0\r\n" : "*0\r\n";
            case "CLIENT":
                return command.Is("CLIENT", "ID") ? Number(connection.Id) : "+OK\r\n";
            case "SUBSCRIBE":
                connection.Channels[words[1]] = 0;
                return connection.Push("subscribe", words[1], connection.Channels.Count);
            case "UNSUBSCRIBE":
                connection.Channels.TryRemove(words[1], out _);
                return connection.Push("unsubscribe", words[1], connection.Channels.Count);
            case "PUBLISH":
                return Number(Publish(words[1], words[2]));
            case "PUBSUB" when command.Is("PUBSUB", "NUMSUB"):
                return "*2\r\n" + Bulk(words[2]) + Number(CountSubscribers(words[2]));
            case "PUBSUB" when command.Is("PUBSUB", "NUMPAT"):
                return Number(0);
            default:
                return $"-ERR unknown command '{words[0]}'\r\n";
        }
    }

    // One char is one byte here (Latin-1), in both directions: the client sends an id of raw bytes, and wants it back.
    private static string Bulk(string value) => string.Create(CultureInfo.InvariantCulture, $"${value.Length}\r\n{value}\r\n");

    private static string Number(long value) => string.Create(CultureInfo.InvariantCulture, $":{value}\r\n");

    /// <inheritdoc/>
    public async ValueTask DisposeAsync()
    {
        await _stop.CancelAsync();
        _listener.Stop();
        await _accepting;
        foreach (var connection in _connections.Keys)
            connection.Dispose();
    }

    private sealed class Connection(int id, TcpClient client) : IDisposable
    {
        private readonly NetworkStream _stream = client.GetStream();
        private readonly byte[] _buffer = new byte[16 * 1024];
        private int _start;
        private int _end;

        public int Id => id;
        public bool Resp3 { get; set; }
        public ConcurrentDictionary<string, byte> Channels { get; } = new(StringComparer.Ordinal);

        public string Push(string kind, string channel, string message) => (Resp3 ? ">3\r\n" : "*3\r\n") + Bulk(kind) + Bulk(channel) + Bulk(message);

        public string Push(string kind, string channel, int count) => (Resp3 ? ">3\r\n" : "*3\r\n") + Bulk(kind) + Bulk(channel) + Number(count);

        public void Send(string reply)
        {
            var bytes = Encoding.Latin1.GetBytes(reply);
            lock (_stream)
                _stream.Write(bytes);
        }

        /// <summary>The words of the next command, or <c>null</c> once the client has closed the connection.</summary>
        public async Task<IReadOnlyList<string>?> ReadAsync(CancellationToken token)
        {
            if (await ReadLineAsync(token) is not { Length: > 1 } header)
                return null;

            var words = new string[int.Parse(header.AsSpan(1), CultureInfo.InvariantCulture)];
            for (var i = 0; i < words.Length; i++)
            {
                var length = int.Parse((await ReadLineAsync(token))!.AsSpan(1), CultureInfo.InvariantCulture);
                var word = new byte[length + 2];
                for (var read = 0; read < word.Length;)
                {
                    if (_start == _end && !await FillAsync(token))
                        return null;
                    var take = Math.Min(word.Length - read, _end - _start);
                    _buffer.AsSpan(_start, take).CopyTo(word.AsSpan(read));
                    _start += take;
                    read += take;
                }

                words[i] = Encoding.Latin1.GetString(word, 0, length);
            }

            return words;
        }

        private async Task<string?> ReadLineAsync(CancellationToken token)
        {
            var line = new StringBuilder();
            while (true)
            {
                if (_start == _end && !await FillAsync(token))
                    return null;
                var next = (char)_buffer[_start++];
                if (next == '\n')
                    return line.ToString(0, line.Length - 1);
                line.Append(next);
            }
        }

        private async Task<bool> FillAsync(CancellationToken token)
        {
            _start = 0;
            _end = await _stream.ReadAsync(_buffer, token);
            return _end > 0;
        }

        public void Dispose() => client.Dispose();
    }
}
