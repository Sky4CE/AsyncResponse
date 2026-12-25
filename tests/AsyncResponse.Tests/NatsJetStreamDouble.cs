using System.Collections.Concurrent;
using System.Globalization;
using System.Net;
using System.Net.Sockets;
using System.Text;
using System.Text.Json.Nodes;

namespace AsyncResponse.Tests;

/// <summary>
/// As much of a nats-server with JetStream as the NATS transport needs of one: streams, durable pull consumers,
/// acknowledgements, and the answers and refusals that go with them. The real client talks to it over a socket, so
/// a test sees what the client itself does with a header, a size or a lost line, which no fake of its interfaces
/// shows. A test can have the server lose what it is sent, or have nobody answer on a subject.
/// </summary>
internal sealed class NatsJetStreamDouble : IAsyncDisposable
{
    private const string Api = "$JS.API.";
    private const string Ack = "$JS.ACK.";

    private readonly TcpListener _listener = new(IPAddress.Loopback, 0);
    private readonly CancellationTokenSource _stop = new();
    private readonly object _gate = new();
    private readonly List<Client> _clients = [];
    private readonly Dictionary<string, Stream> _streams = new(StringComparer.Ordinal);
    private readonly Task _accepting;
    private readonly Timer _clock;
    private int _maxPayload = 1024 * 1024;

    public NatsJetStreamDouble()
    {
        _listener.Start();
        Port = ((IPEndPoint)_listener.LocalEndpoint).Port;
        _accepting = AcceptAsync();
        _clock = new Timer(_ => Tick(), null, TimeSpan.FromMilliseconds(20), TimeSpan.FromMilliseconds(20));
    }

    public int Port { get; }

    public string Url => $"nats://127.0.0.1:{Port}";

    /// <summary>Asked for each message with its subject and its text; <c>true</c>: it got lost on its way here.</summary>
    public Func<string, string, bool> Loses { get; set; } = static (_, _) => false;

    /// <summary>Asked for each message with its subject; <c>true</c>: nobody listens there, as for a consumer or a stream without a leader.</summary>
    public Func<string, bool> NobodyListens { get; set; } = static _ => false;

    /// <summary>Every acknowledgement that a client has sent, the lost ones included, and whether it asked for an answer.</summary>
    public ConcurrentQueue<(string Verb, ulong Sequence, bool Asked)> Acknowledgements { get; } = new();

    /// <summary>Every pull request, refused ones included.</summary>
    public ConcurrentQueue<(string Consumer, long Batch, bool NoWait, TimeSpan Expires, string? PinId)> Pulls { get; } = new();

    /// <summary>The largest message the server takes. A change is told to the clients, as after a reload of its configuration.</summary>
    public int MaxPayload
    {
        get => _maxPayload;
        set
        {
            lock (_gate)
            {
                _maxPayload = value;
                foreach (var client in _clients)
                    client.Send(Info());
            }
        }
    }

    /// <summary>Creates a stream the way an operator does, with further settings by their names on the wire.</summary>
    public void CreateStream(string name, string subject, params (string Setting, JsonNode Value)[] settings)
    {
        var config = new JsonObject { ["name"] = name, ["subjects"] = new JsonArray(subject), ["retention"] = "workqueue", ["discard"] = "new", ["max_msgs"] = 100_000, ["max_age"] = 0L };
        foreach (var (setting, value) in settings)
            config[setting] = value;
        lock (_gate)
            _streams[name] = new Stream(name, AsReceived(config));
    }

    /// <summary>Creates a durable consumer the way an operator does.</summary>
    public void CreateConsumer(string stream, string name, params (string Setting, JsonNode Value)[] settings)
    {
        var config = new JsonObject
        {
            ["name"] = name, ["durable_name"] = name, ["ack_policy"] = "explicit", ["deliver_policy"] = "all", ["replay_policy"] = "instant",
            ["ack_wait"] = 30_000_000_000L, ["max_deliver"] = -1, ["max_ack_pending"] = -1
        };
        foreach (var (setting, value) in settings)
            config[setting] = value;
        lock (_gate)
            _streams[stream].Consumers[name] = new Consumer(name, AsReceived(config));
    }

    /// <summary>The settings as they would come over the wire: a number is then read as whatever number type it is asked for.</summary>
    private static JsonObject AsReceived(JsonObject config) => JsonNode.Parse(config.ToJsonString())!.AsObject();

    public void DeleteStream(string name)
    {
        lock (_gate)
        {
            if (!_streams.Remove(name, out var stream))
                return;

            foreach (var pull in stream.Consumers.Values.SelectMany(static consumer => consumer.Pulls))
                pull.Client.Status(pull.Inbox, pull.Sid, "409 Consumer Deleted");
        }
    }

    public bool Exists(string stream)
    {
        lock (_gate)
            return _streams.ContainsKey(stream);
    }

    public bool Exists(string stream, string consumer)
    {
        lock (_gate)
            return _streams.TryGetValue(stream, out var found) && found.Consumers.ContainsKey(consumer);
    }

    /// <summary>Stores a message with exactly these header lines (each with its line end) and bytes.</summary>
    public ulong Store(string subject, byte[] body, string headerLines = "")
    {
        lock (_gate)
        {
            var stream = _streams.Values.Single(candidate => candidate.Captures(subject));
            var sequence = stream.Add(subject, headerLines.Length == 0 ? [] : Encoding.Latin1.GetBytes("NATS/1.0\r\n" + headerLines + "\r\n"), body);
            Deliver(stream);
            return sequence;
        }
    }

    public ulong Store(string subject, string body, string headerLines = "") => Store(subject, Encoding.UTF8.GetBytes(body), headerLines);

    /// <summary>What a stream holds; empty as well when there is no such stream.</summary>
    public IReadOnlyList<(string Subject, string Headers, byte[] Body)> Messages(string stream)
    {
        lock (_gate)
        {
            return _streams.TryGetValue(stream, out var found)
                ? found.Messages.Values.Select(static message => (message.Subject, Encoding.Latin1.GetString(message.Headers), message.Body)).ToArray()
                : [];
        }
    }

    // ---------------------------------------------------------------- the wire

    private string Info()
        => "INFO {\"server_id\":\"double\",\"server_name\":\"double\",\"version\":\"2.11.4\",\"proto\":1,\"headers\":true,\"jetstream\":true," +
           $"\"max_payload\":{_maxPayload},\"client_id\":1}}\r\n";

    private async Task AcceptAsync()
    {
        try
        {
            while (true)
            {
                var socket = await _listener.AcceptTcpClientAsync(_stop.Token);
                socket.NoDelay = true;
                var client = new Client(socket);
                lock (_gate)
                {
                    _clients.Add(client);
                    client.Send(Info());
                }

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
            await using var input = new BufferedStream(client.Wire, 64 * 1024);
            while (await ReadLineAsync(input) is { } line)
            {
                var words = line.Split(' ', StringSplitOptions.RemoveEmptyEntries);
                if (words.Length == 0)
                    continue;

                byte[] content = [];
                if (words[0] is "PUB" or "HPUB")
                {
                    content = new byte[int.Parse(words[^1], CultureInfo.InvariantCulture) + 2]; // and its line end
                    await input.ReadExactlyAsync(content, _stop.Token);
                }

                lock (_gate)
                    Handle(client, words, content);
            }
        }
        catch (Exception ex) when (ex is OperationCanceledException or IOException or SocketException or ObjectDisposedException)
        {
            // The client or the test is over.
        }
        finally
        {
            lock (_gate)
            {
                _clients.Remove(client);
                foreach (var consumer in _streams.Values.SelectMany(static stream => stream.Consumers.Values))
                    consumer.Pulls.RemoveAll(pull => pull.Client == client);
            }

            client.Dispose();
        }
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

    private void Handle(Client client, string[] words, byte[] content)
    {
        switch (words[0])
        {
            case "PING":
                client.Send("PONG\r\n");
                break;
            case "SUB":
                client.Subscriptions[words[^1]] = words[1];
                break;
            case "UNSUB":
                client.Subscriptions.Remove(words[1]);
                foreach (var consumer in _streams.Values.SelectMany(static stream => stream.Consumers.Values))
                    consumer.Pulls.RemoveAll(pull => pull.Client == client && pull.Sid == words[1]);
                break;
            case "PUB":
                Publish(client, words[1], words.Length == 4 ? words[2] : null, [], content[..^2]);
                break;
            case "HPUB":
                var headerLength = int.Parse(words[^2], CultureInfo.InvariantCulture);
                Publish(client, words[1], words.Length == 5 ? words[2] : null, content[..headerLength], content[headerLength..^2]);
                break;
        }
    }

    private void Publish(Client client, string subject, string? replyTo, byte[] headers, byte[] body)
    {
        if (subject.StartsWith(Ack, StringComparison.Ordinal))
            Acknowledgements.Enqueue((VerbOf(body), SequenceOf(subject), replyTo is not null));
        if (Loses(subject, body.Length > 200 ? "" : Encoding.UTF8.GetString(body)))
            return;

        string? answer = null;
        if (!NobodyListens(subject))
        {
            answer = subject.StartsWith(Api, StringComparison.Ordinal) ? Answer(client, subject[Api.Length..], replyTo, body)
                : subject.StartsWith(Ack, StringComparison.Ordinal) ? Settle(subject, body)
                : _streams.Values.FirstOrDefault(stream => stream.Captures(subject)) is { } captured ? Take(captured, subject, headers, body)
                : null;
        }

        if (replyTo is null || client.SidOf(replyTo) is not { } sid)
            return;

        if (answer is null)
            client.Status(replyTo, sid, "503");
        else if (answer != Later)
            client.Send($"MSG {replyTo} {sid} {Encoding.UTF8.GetByteCount(answer)}\r\n{answer}\r\n");
    }

    /// <summary>The answer of a request that is answered by messages, now or later.</summary>
    private const string Later = "later";

    // ---------------------------------------------------------------- streams

    private string Take(Stream stream, string subject, byte[] headers, byte[] body)
    {
        if (headers.Length > ushort.MaxValue)
            return Error(400, 10097, "header size exceeds maximum allowed of 64k");
        if (stream.Config["max_msg_size"]?.GetValue<long>() is > 0 and var limit && headers.Length + body.Length > limit)
            return Error(400, 10054, "message size exceeds maximum allowed");

        const string idHeader = "Nats-Msg-Id: ";
        var text = Encoding.Latin1.GetString(headers);
        if (text.IndexOf(idHeader, StringComparison.Ordinal) is >= 0 and var at)
        {
            var id = text[(at + idHeader.Length)..text.IndexOf('\r', at)];
            if (!stream.Ids.TryAdd(id, stream.LastSequence + 1))
                return $"{{\"stream\":\"{stream.Name}\",\"seq\":{stream.Ids[id]},\"duplicate\":true}}";
        }

        var sequence = stream.Add(subject, headers, body);
        Deliver(stream);
        return $"{{\"stream\":\"{stream.Name}\",\"seq\":{sequence}}}";
    }

    private string? Answer(Client client, string request, string? replyTo, byte[] body)
    {
        var words = request.Split('.');
        var asked = body.Length == 0 ? null : JsonNode.Parse(body)!.AsObject();
        switch (words)
        {
            case ["STREAM", "INFO", var name]:
                return _streams.TryGetValue(name, out var stream) ? stream.Describe() : NoStream;
            case ["STREAM", "CREATE", var name]:
                if (_streams.TryGetValue(name, out var there))
                    return JsonNode.DeepEquals(there.Config, asked) ? there.Describe() : Error(400, 10058, "stream name already in use with a different configuration");
                _streams[name] = new Stream(name, asked!);
                return _streams[name].Describe();
            case ["STREAM", "MSG", "GET", var name]:
                if (!_streams.TryGetValue(name, out var holder))
                    return NoStream;
                return holder.Messages.TryGetValue(asked!["seq"]!.GetValue<ulong>(), out var message) ? message.Describe() : Error(404, 10037, "no message found");
            case ["CONSUMER", "INFO", var name, var consumer]:
                return !_streams.TryGetValue(name, out var source) ? NoStream
                    : source.Consumers.TryGetValue(consumer, out var found) ? found.Describe(source)
                    : Error(404, 10014, "consumer not found");
            case ["CONSUMER", "CREATE", var name, var consumer, ..]:
                if (!_streams.TryGetValue(name, out var target))
                    return NoStream;
                target.Consumers.TryAdd(consumer, new Consumer(consumer, asked!["config"]!.DeepClone().AsObject()));
                return target.Consumers[consumer].Describe(target);
            case ["CONSUMER", "MSG", "NEXT", var name, var consumer]:
                if (!_streams.TryGetValue(name, out var pulled) || !pulled.Consumers.TryGetValue(consumer, out var puller))
                    return null;
                Pull(client, pulled, puller, replyTo!, asked!);
                return Later;
            default:
                return null;
        }
    }

    private static string NoStream => Error(404, 10059, "stream not found");

    private static string Error(int code, int number, string text)
        => $"{{\"type\":\"error\",\"error\":{{\"code\":{code},\"err_code\":{number},\"description\":\"{text}\"}}}}";

    // ---------------------------------------------------------------- pull requests

    private void Pull(Client client, Stream stream, Consumer consumer, string inbox, JsonObject asked)
    {
        var batch = asked["batch"]?.GetValue<long>() ?? 1;
        var noWait = asked["no_wait"]?.GetValue<bool>() ?? false;
        var expires = Nanoseconds(asked["expires"]);
        var pinId = asked["id"]?.GetValue<string>();
        Pulls.Enqueue((consumer.Name, batch, noWait, expires, pinId));
        if (client.SidOf(inbox) is not { } sid)
            return;

        var config = consumer.Config;
        if (config["max_batch"]?.GetValue<long>() is > 0 and var most && batch > most)
        {
            client.Status(inbox, sid, $"409 Exceeded MaxRequestBatch of {most}");
            return;
        }

        if (Nanoseconds(config["max_expires"]) is var longest && longest > TimeSpan.Zero && expires > longest)
        {
            client.Status(inbox, sid, $"409 Exceeded MaxRequestExpires of {longest.TotalSeconds}s");
            return;
        }

        if (config["priority_groups"] is JsonArray { Count: > 0 } && asked["group"] is null)
        {
            client.Status(inbox, sid, "400 Bad Request - Priority Group missing");
            return;
        }

        // nats-server says this and works on the request all the same.
        if (pinId is not null && config["priority_policy"]?.GetValue<string>() != "pinned_client")
            client.Status(inbox, sid, "400 Bad Request - Not a Pinned Client Priority consumer");

        var pull = new PullRequest(client, sid, inbox, noWait ? DateTime.MaxValue : DateTime.UtcNow + expires, Nanoseconds(asked["idle_heartbeat"])) { Left = batch };
        consumer.Pulls.Add(pull);
        Deliver(stream);
        if (noWait && consumer.Pulls.Remove(pull))
            client.Status(inbox, sid, "404 No Messages");
    }

    private static void Deliver(Stream stream)
    {
        foreach (var consumer in stream.Consumers.Values)
        {
            while (consumer.Pulls.Count > 0 && consumer.Next(stream) is { } message)
            {
                var pull = consumer.Pulls[0];
                if (--pull.Left == 0)
                    consumer.Pulls.RemoveAt(0);
                pull.LastSign = DateTime.UtcNow;

                if (!consumer.Pending.TryGetValue(message.Sequence, out var pending))
                    consumer.Pending[message.Sequence] = pending = new PendingMessage();
                pending.Deliveries++;
                pending.Due = DateTime.UtcNow + consumer.AckWait;
                pull.Client.Message(
                    message,
                    pull.Sid,
                    $"{Ack}{stream.Name}.{consumer.Name}.{pending.Deliveries}.{message.Sequence}.{++consumer.Delivered}.{(message.StoredAt - DateTimeOffset.UnixEpoch).Ticks * 100}.0");
            }
        }
    }

    /// <summary>What a real server does by its own clock: ack waits and pull requests that end, and signs of life.</summary>
    private void Tick()
    {
        lock (_gate)
        {
            var now = DateTime.UtcNow;
            foreach (var stream in _streams.Values)
            {
                foreach (var consumer in stream.Consumers.Values)
                {
                    foreach (var (sequence, pending) in consumer.Pending)
                    {
                        if (pending.Due > now)
                            continue;

                        pending.Due = DateTime.MaxValue;
                        consumer.Again.Add(sequence);
                    }

                    foreach (var pull in consumer.Pulls.ToArray())
                    {
                        if (pull.Expires <= now)
                        {
                            consumer.Pulls.Remove(pull);
                            pull.Client.Status(pull.Inbox, pull.Sid, "408 Request Timeout");
                        }
                        else if (pull.Heartbeat > TimeSpan.Zero && now - pull.LastSign >= pull.Heartbeat)
                        {
                            pull.LastSign = now;
                            pull.Client.Status(pull.Inbox, pull.Sid, "100 Idle Heartbeat");
                        }
                    }
                }

                Deliver(stream);
            }
        }
    }

    // ---------------------------------------------------------------- acknowledgements

    private static string VerbOf(byte[] body) => Encoding.ASCII.GetString(body).Split(' ')[0];

    // $JS.ACK.<stream>.<consumer>.<delivered>.<stream sequence>.<consumer sequence>.<time>.<pending>
    private static ulong SequenceOf(string subject) => ulong.Parse(subject.Split('.')[5], CultureInfo.InvariantCulture);

    private string? Settle(string subject, byte[] body)
    {
        var words = subject.Split('.');
        if (!_streams.TryGetValue(words[2], out var stream) || !stream.Consumers.TryGetValue(words[3], out var consumer))
            return null;

        var sequence = SequenceOf(subject);
        consumer.Pending.TryGetValue(sequence, out var pending);
        switch (VerbOf(body))
        {
            case "+WPI":
                if (pending is not null && !consumer.Again.Contains(sequence))
                    pending.Due = DateTime.UtcNow + consumer.AckWait;
                break;
            case "-NAK":
                if (pending is null)
                    break;
                var delay = body.Length > 5 ? Nanoseconds(JsonNode.Parse(body.AsSpan(5))!["delay"]) : TimeSpan.Zero;
                pending.Due = DateTime.UtcNow + delay;
                break;
            default:
                consumer.Pending.Remove(sequence);
                consumer.Again.Remove(sequence);
                if (stream.Config["retention"]?.GetValue<string>() == "workqueue")
                    stream.Messages.Remove(sequence);
                break;
        }

        return ""; // also for a message that was acknowledged before
    }

    private static TimeSpan Nanoseconds(JsonNode? value) => TimeSpan.FromTicks((value?.GetValue<long>() ?? 0) / 100);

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

    public async ValueTask DisposeAsync()
    {
        await _clock.DisposeAsync();
        await _stop.CancelAsync();
        _listener.Stop();
        await _accepting;
        lock (_gate)
        {
            foreach (var client in _clients)
                client.Dispose();
        }
    }

    // ---------------------------------------------------------------- what the server knows. Used under its lock only.

    private sealed record StoredMessage(ulong Sequence, string Subject, byte[] Headers, byte[] Body, DateTimeOffset StoredAt)
    {
        public string Describe()
            => new JsonObject
            {
                ["message"] = new JsonObject
                {
                    ["subject"] = Subject, ["seq"] = Sequence, ["hdrs"] = Convert.ToBase64String(Headers), ["data"] = Convert.ToBase64String(Body), ["time"] = StoredAt
                }
            }.ToJsonString();
    }

    private sealed class Stream(string name, JsonObject config)
    {
        private readonly DateTimeOffset _created = DateTimeOffset.UtcNow;

        public string Name => name;
        public JsonObject Config { get; } = config.DeepClone().AsObject();
        public SortedDictionary<ulong, StoredMessage> Messages { get; } = [];
        public Dictionary<string, Consumer> Consumers { get; } = new(StringComparer.Ordinal);
        public Dictionary<string, ulong> Ids { get; } = new(StringComparer.Ordinal);
        public ulong LastSequence { get; private set; }

        public bool Captures(string subject) => Config["subjects"]!.AsArray().Any(pattern => Matches(pattern!.GetValue<string>(), subject));

        public ulong Add(string subject, byte[] headers, byte[] body)
        {
            Messages[++LastSequence] = new StoredMessage(LastSequence, subject, headers, body, DateTimeOffset.UtcNow);
            return LastSequence;
        }

        public string Describe()
            => new JsonObject
            {
                ["config"] = Config.DeepClone(), ["created"] = _created,
                ["state"] = new JsonObject { ["messages"] = Messages.Count, ["last_seq"] = LastSequence, ["consumer_count"] = Consumers.Count }
            }.ToJsonString();
    }

    private sealed class PendingMessage
    {
        public int Deliveries { get; set; }

        /// <summary>When it is delivered again, unless it is acknowledged or held before.</summary>
        public DateTime Due { get; set; }
    }

    private sealed class Consumer(string name, JsonObject config)
    {
        private ulong _next = 1;

        public string Name => name;
        public JsonObject Config => config;
        public Dictionary<ulong, PendingMessage> Pending { get; } = [];
        public SortedSet<ulong> Again { get; } = [];
        public List<PullRequest> Pulls { get; } = [];
        public ulong Delivered { get; set; }

        public TimeSpan AckWait => Nanoseconds(config["ack_wait"]) is { Ticks: > 0 } set ? set : TimeSpan.FromSeconds(30);

        public StoredMessage? Next(Stream stream)
        {
            while (Again.Count > 0)
            {
                var again = Again.Min;
                Again.Remove(again);
                if (stream.Messages.TryGetValue(again, out var message))
                    return message;
                Pending.Remove(again);
            }

            for (; _next <= stream.LastSequence; _next++)
            {
                if (stream.Messages.TryGetValue(_next, out var message) && Takes(message.Subject))
                {
                    _next++;
                    return message;
                }
            }

            return null;
        }

        private bool Takes(string subject)
        {
            string[] filters = [.. (config["filter_subjects"]?.AsArray() ?? []).Append(config["filter_subject"]).Select(static filter => filter?.GetValue<string>()).OfType<string>().Where(static filter => filter.Length > 0)];
            return filters.Length == 0 || filters.Any(filter => Matches(filter, subject));
        }

        public string Describe(Stream stream)
            => new JsonObject
            {
                ["stream_name"] = stream.Name, ["name"] = name, ["created"] = DateTimeOffset.UtcNow, ["config"] = config.DeepClone(),
                ["delivered"] = new JsonObject { ["consumer_seq"] = Delivered, ["stream_seq"] = _next - 1 }, ["ack_floor"] = new JsonObject(),
                ["num_ack_pending"] = Pending.Count, ["num_waiting"] = Pulls.Count
            }.ToJsonString();
    }

    private sealed class PullRequest(Client client, string sid, string inbox, DateTime expires, TimeSpan heartbeat)
    {
        public Client Client => client;
        public string Sid => sid;
        public string Inbox => inbox;
        public DateTime Expires => expires;
        public TimeSpan Heartbeat => heartbeat;
        public long Left { get; set; }
        public DateTime LastSign { get; set; } = DateTime.UtcNow;
    }

    private sealed class Client(TcpClient socket) : IDisposable
    {
        public NetworkStream Wire { get; } = socket.GetStream();

        /// <summary>Subjects by the id the client gave each subscription.</summary>
        public Dictionary<string, string> Subscriptions { get; } = new(StringComparer.Ordinal);

        public string? SidOf(string subject) => Subscriptions.FirstOrDefault(subscription => Matches(subscription.Value, subject)).Key;

        public void Status(string subject, string sid, string status)
        {
            var header = $"NATS/1.0 {status}\r\n\r\n";
            Send($"HMSG {subject} {sid} {header.Length} {header.Length}\r\n{header}\r\n");
        }

        public void Message(StoredMessage message, string sid, string replyTo)
        {
            var size = message.Headers.Length + message.Body.Length;
            Send(message.Headers.Length == 0
                ? $"MSG {message.Subject} {sid} {replyTo} {size}\r\n"
                : $"HMSG {message.Subject} {sid} {replyTo} {message.Headers.Length} {size}\r\n");
            Send(message.Headers);
            Send(message.Body);
            Send("\r\n");
        }

        public void Send(string text) => Send(Encoding.UTF8.GetBytes(text));

        private void Send(byte[] bytes)
        {
            try
            {
                Wire.Write(bytes);
            }
            catch (Exception ex) when (ex is IOException or ObjectDisposedException)
            {
                // It has gone.
            }
        }

        public void Dispose() => socket.Dispose();
    }
}
