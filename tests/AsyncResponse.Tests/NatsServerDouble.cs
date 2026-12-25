using System.Collections.Concurrent;
using System.Globalization;
using System.Net;
using System.Net.Sockets;
using System.Text;

namespace AsyncResponse.Tests;

/// <summary>
/// As much of a nats-server as the real client needs for core messages: subscriptions with wildcards,
/// requests with "no responders", and the errors nats-server reports for what it refuses. It handles
/// everything one client sends in order, and lets a test step in between.
/// </summary>
internal sealed class NatsServerDouble : IAsyncDisposable
{
    private readonly TcpListener _listener = new(IPAddress.Loopback, 0);
    private readonly CancellationTokenSource _stop = new();
    private readonly object _gate = new();
    private readonly List<Client> _clients = [];
    private readonly List<Action> _held = [];
    private readonly Task _accepting;
    private int _clientIds;

    public NatsServerDouble()
    {
        _listener.Start();
        Url = $"nats://127.0.0.1:{((IPEndPoint)_listener.LocalEndpoint).Port}";
        _accepting = AcceptAsync();
    }

    public string Url { get; }

    /// <summary>Subjects the users may not publish to.</summary>
    public Func<string, bool> ForbidsPublish { get; set; } = static _ => false;

    /// <summary>Subjects the users may not subscribe to.</summary>
    public Func<string, bool> ForbidsSubscribe { get; set; } = static _ => false;

    /// <summary>How many subscriptions one connection may have, the client's own for its replies included.</summary>
    public int MaxSubscriptions { get; set; } = int.MaxValue;

    /// <summary>Messages that stay here, by subject and whether they are a presence probe, until <see cref="Release"/>.</summary>
    public Func<string, bool, bool> Holds { get; set; } = static (_, _) => false;

    /// <summary>Completes when a message is held for the first time.</summary>
    public TaskCompletionSource Holding { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

    /// <summary>Runs when the server reads that a subscription to a subject ends, and still has it.</summary>
    public Action<string>? BeforeUnsubscribe { get; set; }

    /// <summary>
    /// Every message that was published, whatever became of it. It is listed before it is sent on: whoever subscribes to it
    /// has it for certain only after a ping of their own.
    /// </summary>
    public ConcurrentQueue<(string Subject, string? ReplyTo, bool Probe, string Body)> Published { get; } = new();

    /// <summary>Hands on what was held; from now on nothing is held any more.</summary>
    public void Release()
    {
        lock (_gate)
        {
            Holds = static (_, _) => false;
            var held = _held.ToArray();
            _held.Clear();
            foreach (var route in held)
                route();
        }
    }

    private async Task AcceptAsync()
    {
        try
        {
            while (true)
            {
                var socket = await _listener.AcceptTcpClientAsync(_stop.Token);
                socket.NoDelay = true;
                var client = new Client(socket, Interlocked.Increment(ref _clientIds));
                lock (_gate)
                    _clients.Add(client);
                _ = ServeAsync(client);
            }
        }
        catch (Exception ex) when (ex is OperationCanceledException or SocketException or ObjectDisposedException)
        {
            // The test is over.
        }
    }

    private async Task ServeAsync(Client client)
    {
        try
        {
            client.Send(
                "INFO {\"server_id\":\"double\",\"server_name\":\"double\",\"version\":\"2.11.0\",\"proto\":1,\"headers\":true," +
                $"\"max_payload\":1048576,\"client_id\":{client.Id}}}\r\n");
            await using var input = new BufferedStream(client.Wire);
            while (await ReadLineAsync(input) is { } line)
            {
                var words = line.Split(' ', StringSplitOptions.RemoveEmptyEntries);
                if (words.Length == 0)
                    continue;

                byte[]? body = null;
                if (words[0] is "PUB" or "HPUB")
                {
                    body = new byte[int.Parse(words[^1], CultureInfo.InvariantCulture) + 2]; // and its line end
                    await input.ReadExactlyAsync(body, _stop.Token);
                }

                lock (_gate)
                    Handle(client, words, body);
            }
        }
        catch (Exception ex) when (ex is OperationCanceledException or IOException or SocketException or ObjectDisposedException)
        {
            // The client or the test is over.
        }
        finally
        {
            lock (_gate)
                _clients.Remove(client);
            client.Dispose();
        }
    }

    private void Handle(Client client, string[] words, byte[]? body)
    {
        switch (words[0])
        {
            case "PING":
                client.Send("PONG\r\n");
                break;
            case "SUB":
                if (ForbidsSubscribe(words[1]))
                    client.Send($"-ERR 'Permissions Violation for Subscription to \"{words[1]}\"'\r\n");
                else if (client.Subscriptions.Count >= MaxSubscriptions)
                    client.Send("-ERR 'maximum subscriptions exceeded'\r\n");
                else
                    client.Subscriptions[words[^1]] = words[1];
                break;
            case "UNSUB":
                if (client.Subscriptions.TryGetValue(words[1], out var ending))
                    BeforeUnsubscribe?.Invoke(ending);
                client.Subscriptions.Remove(words[1]);
                break;
            case "PUB":
                Publish(client, words[1], words.Length == 4 ? words[2] : null, headerLength: 0, body!);
                break;
            case "HPUB":
                Publish(client, words[1], words.Length == 5 ? words[2] : null, int.Parse(words[^2], CultureInfo.InvariantCulture), body!);
                break;
        }
    }

    private void Publish(Client client, string subject, string? replyTo, int headerLength, byte[] content)
    {
        var probe = headerLength > 0 && Encoding.ASCII.GetString(content, 0, headerLength).Contains("AR-Probe", StringComparison.Ordinal);
        Published.Enqueue((subject, replyTo, probe, Encoding.UTF8.GetString(content, headerLength, content.Length - 2 - headerLength)));
        if (ForbidsPublish(subject))
        {
            client.Send($"-ERR 'Permissions Violation for Publish to \"{subject}\"'\r\n");
            return;
        }

        if (Holds(subject, probe))
        {
            _held.Add(() => Route(client, subject, replyTo, headerLength, content));
            Holding.TrySetResult();
            return;
        }

        Route(client, subject, replyTo, headerLength, content);
    }

    private void Route(Client from, string subject, string? replyTo, int headerLength, byte[] content)
    {
        var delivered = false;
        foreach (var client in _clients)
        {
            foreach (var (sid, pattern) in client.Subscriptions)
            {
                if (!Matches(pattern, subject))
                    continue;

                delivered = true;
                var length = content.Length - 2;
                client.Send(
                    (headerLength > 0
                        ? $"HMSG {subject} {sid} {(replyTo is null ? "" : replyTo + " ")}{headerLength} {length}\r\n"
                        : $"MSG {subject} {sid} {(replyTo is null ? "" : replyTo + " ")}{length}\r\n"),
                    content);
            }
        }

        if (!delivered && replyTo is not null && from.Subscriptions.FirstOrDefault(inbox => Matches(inbox.Value, replyTo)) is { Key: { } replies })
            from.Send($"HMSG {replyTo} {replies} 16 16\r\nNATS/1.0 503\r\n\r\n\r\n");
    }

    private static bool Matches(string pattern, string subject)
    {
        var expected = pattern.Split('.');
        var tokens = subject.Split('.');
        for (var i = 0; i < expected.Length; i++)
        {
            if (expected[i] == ">")
                return i < tokens.Length;
            if (i >= tokens.Length || (expected[i] != "*" && expected[i] != tokens[i]))
                return false;
        }

        return expected.Length == tokens.Length;
    }

    private async Task<string?> ReadLineAsync(BufferedStream input)
    {
        var line = new List<byte>();
        var next = new byte[1];
        while (await input.ReadAsync(next, _stop.Token) == 1)
        {
            if (next[0] == (byte)'\n')
                return Encoding.UTF8.GetString(line.ToArray()).TrimEnd('\r');
            line.Add(next[0]);
        }

        return null;
    }

    public async ValueTask DisposeAsync()
    {
        await _stop.CancelAsync();
        _listener.Stop();
        await _accepting;
        lock (_gate)
        {
            foreach (var client in _clients)
                client.Dispose();
        }
    }

    /// <summary>One connection. Used under the server's lock only, except for reading.</summary>
    private sealed class Client(TcpClient socket, int id) : IDisposable
    {
        public int Id => id;

        public NetworkStream Wire { get; } = socket.GetStream();

        /// <summary>Subjects by the id the client gave each subscription.</summary>
        public Dictionary<string, string> Subscriptions { get; } = new(StringComparer.Ordinal);

        public void Send(string line, byte[]? content = null)
        {
            try
            {
                Wire.Write(Encoding.UTF8.GetBytes(line));
                if (content is not null)
                    Wire.Write(content);
            }
            catch (Exception ex) when (ex is IOException or ObjectDisposedException)
            {
                // It has gone.
            }
        }

        public void Dispose() => socket.Dispose();
    }
}
