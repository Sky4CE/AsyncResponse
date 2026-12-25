using AsyncResponse.Channels.NATS;
using AsyncResponse.Transports.NATS;
using Microsoft.Extensions.Logging;
using Moq;
using NATS.Client.JetStream;
using NATS.Client.JetStream.Models;
using NATS.Client.KeyValueStore;
using System.Collections.Concurrent;
using System.Runtime.CompilerServices;
using System.Text;
using System.Threading.Channels;

namespace AsyncResponse.Tests;

/// <summary>A logger whose <see cref="IsEnabled"/> always returns true so <c>IsEnabled</c>-guarded log
/// statements are exercised in coverage (NullLogger reports false and skips them).</summary>
internal class TestLogger : ILogger
{
    public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;
    public bool IsEnabled(LogLevel logLevel) => true;
    public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter) { }
}

internal sealed class TestLogger<T> : TestLogger, ILogger<T>;

/// <summary>
/// A recording logger that can be told to throw on messages containing a fragment — for pinning
/// fire-and-forget paths that must catch and log a failure escaping their own body (a throwing
/// logger provider is the realistic escape).
/// </summary>
internal sealed class RecordingThrowingLogger<T> : ILogger<T>
{
    private readonly object _gate = new();
    private readonly List<(LogLevel Level, string Message, Exception? Exception)> _entries = [];

    public string? ThrowOnMessageContaining { get; set; }

    public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;
    public bool IsEnabled(LogLevel logLevel) => true;

    public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
    {
        var message = formatter(state, exception);
        if (ThrowOnMessageContaining is { } fragment && message.Contains(fragment, StringComparison.Ordinal))
            throw new InvalidOperationException($"Logger provider failed while logging: {message}");

        lock (_gate)
            _entries.Add((logLevel, message, exception));
    }

    public bool HasEntry(LogLevel level, string messageFragment)
        => CountEntries(level, messageFragment) > 0;

    public int CountEntries(LogLevel level, string messageFragment)
    {
        lock (_gate)
            return _entries.Count(entry => entry.Level == level && entry.Message.Contains(messageFragment, StringComparison.Ordinal));
    }
}

/// <summary>A controllable <see cref="TimeProvider"/> for deterministic expiry tests.</summary>
internal sealed class TestTimeProvider : TimeProvider
{
    public DateTimeOffset Now { get; set; } = new DateTimeOffset(2026, 1, 1, 0, 0, 0, TimeSpan.Zero);
    public override DateTimeOffset GetUtcNow() => Now;
    public void Advance(TimeSpan by) => Now += by;
}

/// <summary>
/// The recovery bucket's backing stream as <see cref="NatsKvStoreAdapter"/> reads it: every read is
/// a message get (<c>$JS.API.STREAM.MSG.GET</c>, answered by the stream leader) for the key's
/// subject, never the client's Direct Get. <see cref="Attach"/> wires it into a mocked KV context;
/// then script what the leader holds per key.
/// </summary>
internal sealed class NatsKvLeaderStream
{
    private string _bucket = "asyncresponse-recovery";

    public Mock<INatsJSContext> JetStream { get; } = new();

    public Mock<INatsJSStream> Stream { get; } = new();

    public NatsKvLeaderStream Attach(Mock<INatsKVContext> context, string bucket = "asyncresponse-recovery")
    {
        _bucket = bucket;
        context.SetupGet(c => c.JetStreamContext).Returns(JetStream.Object);
        JetStream.Setup(j => j.GetStreamAsync("KV_" + bucket, It.IsAny<StreamInfoRequest?>(), It.IsAny<CancellationToken>()))
            .ReturnsAsync(Stream.Object);
        return this;
    }

    /// <summary>The key's latest message is a value written at <paramref name="revision"/>.</summary>
    public void Value(string key, string value, ulong revision)
        => Latest(key, revision, Encoding.UTF8.GetBytes(value), headers: null);

    /// <summary>The key's latest message is a marker carrying <paramref name="headers"/> (e.g. <c>KV-Operation: DEL</c>).</summary>
    public void Marker(string key, ulong revision, params string[] headers)
        => Latest(key, revision, default, EncodeHeaders(headers));

    /// <summary>The key's subject has no message at all: JetStream answers 404 / 10037 "no message found".</summary>
    public void Nothing(string key)
        => Stream.Setup(s => s.GetAsync(ForKey(key), It.IsAny<CancellationToken>()))
            .ThrowsAsync(new NatsJSApiException(new ApiError { Code = 404, ErrCode = 10037, Description = "no message found" }));

    public void Fails(string key, Exception error)
        => Stream.Setup(s => s.GetAsync(ForKey(key), It.IsAny<CancellationToken>())).ThrowsAsync(error);

    public void Latest(string key, ulong revision, ReadOnlyMemory<byte> data, string? headers)
        => Stream.Setup(s => s.GetAsync(ForKey(key), It.IsAny<CancellationToken>()))
            .ReturnsAsync(new StreamMsgGetResponse
            {
                Message = new StoredMessage
                {
                    Subject = $"$KV.{_bucket}.{key}",
                    Seq = revision,
                    Data = data,
                    Time = DateTimeOffset.UtcNow,
                    Hdrs = headers
                }
            });

    /// <summary>A NATS header block as the message-get API returns it: base64 of <c>NATS/1.0</c> plus the header lines.</summary>
    public static string EncodeHeaders(params string[] headers)
        => Convert.ToBase64String(Encoding.UTF8.GetBytes("NATS/1.0\r\n" + string.Concat(headers.Select(h => h + "\r\n")) + "\r\n"));

    private StreamMsgGetRequest ForKey(string key)
    {
        var subject = $"$KV.{_bucket}.{key}";
        return It.Is<StreamMsgGetRequest>(r => r.LastBySubj == subject && r.Seq == 0 && r.NextBySubj == null);
    }
}

/// <summary>
/// In-memory <see cref="INatsKvStore"/> backed by a dictionary with per-key revisions, for
/// recovery-store tests. Revisions make the store's optimistic CAS paths real: a conditional write
/// or delete with a stale revision fails exactly like NATS KV, so retry loops are exercised.
/// </summary>
internal sealed class FakeNatsKvStore : INatsKvStore
{
    private readonly object _gate = new();
    private readonly Dictionary<string, ulong> _revisions = new(StringComparer.Ordinal);
    private ulong _revisionCounter;

    public readonly Dictionary<string, string> Entries = new(StringComparer.Ordinal);

    /// <summary>
    /// The KV delete marker each removal leaves behind, with the time it was written — NATS KV
    /// keeps it (History = 1) until the bucket's MaxAge, unless the maintenance pass purges it. A
    /// value written to the key afterwards supersedes it. Seeded directly by tests as needed.
    /// </summary>
    public readonly Dictionary<string, DateTimeOffset> DeleteMarkers = new(StringComparer.Ordinal);

    /// <summary>The <c>olderThan</c> of every <see cref="PurgeDeleteMarkersAsync"/> call, in order.</summary>
    public readonly List<TimeSpan> PurgeRequests = new();

    /// <summary>Completed when a delete-marker purge pass has finished.</summary>
    public TaskCompletionSource PurgeCompleted { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

    /// <summary>Awaited inside <see cref="PurgeDeleteMarkersAsync"/> before it purges, to hold a pass open.</summary>
    public Func<Task>? PurgeGate { get; set; }

    public int PutCount, DeleteCount;

    /// <summary>Total characters of every value written by a create or an update.</summary>
    public long WrittenChars;
    public int ForcedCreateConflicts { get; set; }
    public int ForcedUpdateConflicts { get; set; }
    public int ForcedDeleteConflicts { get; set; }
    public Exception? DeleteException { get; set; }

    /// <summary>
    /// One-shot hook that runs after a successful <see cref="GetAsync"/>, before the value is
    /// returned — lets a test interleave a competing write between a CAS read and its conditional
    /// write deterministically. Cleared before it runs so a re-entrant store call cannot recurse.
    /// </summary>
    public Func<string, Task>? AfterGet;

    public Task<bool> TryCreateAsync(string key, string value, CancellationToken cancellationToken)
    {
        lock (_gate)
        {
            if (ForcedCreateConflicts > 0)
            {
                ForcedCreateConflicts--;
                return Task.FromResult(false);
            }

            if (Entries.ContainsKey(key))
                return Task.FromResult(false);

            PutCount++;
            WrittenChars += value.Length;
            Entries[key] = value;
            DeleteMarkers.Remove(key);
            _revisions[key] = ++_revisionCounter;
            return Task.FromResult(true);
        }
    }

    public Task<bool> TryUpdateAsync(string key, string value, ulong expectedRevision, CancellationToken cancellationToken)
    {
        lock (_gate)
        {
            if (ForcedUpdateConflicts > 0)
            {
                ForcedUpdateConflicts--;
                return Task.FromResult(false);
            }

            if (!Entries.ContainsKey(key) || !_revisions.TryGetValue(key, out var revision) || revision != expectedRevision)
                return Task.FromResult(false);

            PutCount++;
            WrittenChars += value.Length;
            Entries[key] = value;
            _revisions[key] = ++_revisionCounter;
            return Task.FromResult(true);
        }
    }

    /// <summary>Simulated round-trip latency of every <see cref="GetAsync"/> (none by default).</summary>
    public TimeSpan GetLatency { get; set; }

    /// <summary>When set, <see cref="GetAsync"/> throws the returned exception for a key it maps to one.</summary>
    public Func<string, Exception?>? GetFailure { get; set; }

    private int _getsInFlight;
    private int _peakGetsInFlight;
    private int _getCount;

    /// <summary>The most <see cref="GetAsync"/> calls observed in flight at once.</summary>
    public int PeakGetsInFlight => Volatile.Read(ref _peakGetsInFlight);

    /// <summary>How many <see cref="GetAsync"/> calls were made.</summary>
    public int GetCount => Volatile.Read(ref _getCount);

    public void ResetGetStatistics()
    {
        Volatile.Write(ref _peakGetsInFlight, 0);
        Volatile.Write(ref _getCount, 0);
    }

    private int _listings;
    private int _getsWhileListing;
    private int _keysListed;

    /// <summary>How many keys all <see cref="GetKeysAsync"/> calls together have handed out.</summary>
    public int KeysListed => Volatile.Read(ref _keysListed);

    /// <summary>Somebody else has removed the entry.</summary>
    public void Remove(string key)
    {
        lock (_gate)
        {
            Entries.Remove(key);
            _revisions.Remove(key);
        }
    }

    /// <summary>How many <see cref="GetAsync"/> calls were made while a <see cref="GetKeysAsync"/> had not come to its end.</summary>
    public int GetsWhileListing => Volatile.Read(ref _getsWhileListing);

    public async Task<NatsKvEntry?> GetAsync(string key, CancellationToken cancellationToken)
    {
        Interlocked.Increment(ref _getCount);
        if (Volatile.Read(ref _listings) > 0)
            Interlocked.Increment(ref _getsWhileListing);
        var inFlight = Interlocked.Increment(ref _getsInFlight);
        try
        {
            int peak;
            while (inFlight > (peak = Volatile.Read(ref _peakGetsInFlight))
                   && Interlocked.CompareExchange(ref _peakGetsInFlight, inFlight, peak) != peak)
            {
            }

            if (GetLatency > TimeSpan.Zero)
                await Task.Delay(GetLatency, cancellationToken);
            if (GetFailure?.Invoke(key) is { } failure)
                throw failure;

            return await GetEntryAsync(key);
        }
        finally
        {
            Interlocked.Decrement(ref _getsInFlight);
        }
    }

    private async Task<NatsKvEntry?> GetEntryAsync(string key)
    {
        NatsKvEntry? result;
        lock (_gate)
        {
            if (!Entries.TryGetValue(key, out var value))
            {
                result = null;
            }
            else
            {
                // Entries seeded directly by a test carry no revision yet; assign one lazily so
                // conditional writes against seeded data behave like NATS KV.
                if (!_revisions.TryGetValue(key, out var revision))
                {
                    revision = ++_revisionCounter;
                    _revisions[key] = revision;
                }

                result = new NatsKvEntry(value, revision);
            }
        }

        if (result is not null && AfterGet is { } hook)
        {
            AfterGet = null;
            await hook(key);
        }

        return result;
    }

    public Task<bool> TryDeleteAsync(string key, ulong expectedRevision, CancellationToken cancellationToken)
    {
        if (DeleteException is not null)
            throw DeleteException;

        lock (_gate)
        {
            if (ForcedDeleteConflicts > 0)
            {
                ForcedDeleteConflicts--;
                return Task.FromResult(false);
            }

            if (!_revisions.TryGetValue(key, out var revision) || revision != expectedRevision)
                return Task.FromResult(false);

            DeleteCount++;
            _revisions.Remove(key);
            if (Entries.Remove(key))
            {
                DeleteMarkers[key] = DateTimeOffset.UtcNow;
                return Task.FromResult(true);
            }

            return Task.FromResult(false);
        }
    }

    public async Task<long> PurgeDeleteMarkersAsync(TimeSpan olderThan, CancellationToken cancellationToken)
    {
        try
        {
            if (PurgeGate is { } gate)
                await gate();

            lock (_gate)
            {
                PurgeRequests.Add(olderThan);
                var cutoff = DateTimeOffset.UtcNow - olderThan;
                var stale = DeleteMarkers.Where(marker => marker.Value <= cutoff).Select(marker => marker.Key).ToList();
                foreach (var key in stale)
                    DeleteMarkers.Remove(key);
                return stale.Count;
            }
        }
        finally
        {
            PurgeCompleted.TrySetResult();
        }
    }

    public async IAsyncEnumerable<string> GetKeysAsync([EnumeratorCancellation] CancellationToken cancellationToken)
    {
        string[] keys;
        lock (_gate)
            keys = Entries.Keys.ToArray();

        Interlocked.Increment(ref _listings);
        try
        {
            foreach (var key in keys)
            {
                cancellationToken.ThrowIfCancellationRequested();
                Interlocked.Increment(ref _keysListed);
                yield return key;
                await Task.Yield();
            }
        }
        finally
        {
            Interlocked.Decrement(ref _listings);
        }
    }
}

/// <summary>
/// Fake <see cref="INatsResponseChannelClient"/>: <see cref="RequestAsync"/> returns a configurable
/// outcome and, on a non-probe delivery to a live subscription, fans the payload into the subscriber
/// (mirroring real NATS request/reply). Tests can also push messages directly.
/// </summary>
internal sealed class FakeNatsResponseChannelClient : INatsResponseChannelClient
{
    public NatsDeliveryOutcome NextOutcome { get; set; } = NatsDeliveryOutcome.Replied;
    public Func<bool, NatsDeliveryOutcome>? OutcomeForProbe { get; set; }
    public Exception? RequestException { get; set; }

    /// <summary>
    /// Per-call outcomes for non-probe deliveries, consumed in order before falling back to
    /// <see cref="NextOutcome"/>. Needed for the re-publish path, where the first delivery finds no
    /// responders and the retry after the live-subscriber re-check has to behave differently.
    /// </summary>
    public readonly Queue<NatsDeliveryOutcome> DeliveryOutcomes = new();
    public readonly List<(string Subject, string? Payload, bool Probe)> Requests = new();
    public readonly List<string> SubscribedSubjects = new();
    public int FlushCount;

    private FakeSubscription? _subscription;
    private int _subscriptionDisposeCount;
    public bool HasSubscription => _subscription is not null;
    public int SubscriptionDisposeCount => Volatile.Read(ref _subscriptionDisposeCount);

    /// <summary>
    /// Replaces the subscription's default teardown (complete the stream) so a test can make it
    /// throw or hang without a bespoke <see cref="INatsChannelSubscription"/> implementation. The
    /// dispose count still increments, so exactly-once teardown stays assertable.
    /// </summary>
    public Func<ValueTask>? SubscriptionDisposeOverride { get; set; }

    /// <summary>Invoked whenever the live subscription is disposed, before its teardown runs.</summary>
    public Action? SubscriptionDisposing { get; set; }

    /// <summary>The lifetime token the channel handed to the live subscription.</summary>
    public CancellationToken SubscriptionLifetime { get; private set; }

    /// <summary>
    /// Awaited inside <see cref="SubscribeAsync"/> with the token the channel handed it, before the
    /// subscription exists — e.g. a connection that is reconnecting (NATS.Net waits on that token
    /// for the connection to reopen).
    /// </summary>
    public Func<CancellationToken, Task>? SubscribeBehavior { get; set; }

    /// <summary>Awaited inside <see cref="FlushAsync"/> with the token the channel handed it.</summary>
    public Func<CancellationToken, Task>? FlushBehavior { get; set; }

    public Task<NatsDeliveryOutcome> RequestAsync(string subject, string? payload, bool probe, TimeSpan timeout, CancellationToken cancellationToken)
    {
        if (RequestException is not null)
            throw RequestException;

        Requests.Add((subject, payload, probe));
        var outcome = OutcomeForProbe is not null && probe
            ? OutcomeForProbe(probe)
            : !probe && DeliveryOutcomes.Count > 0
                ? DeliveryOutcomes.Dequeue()
                : NextOutcome;

        if (!probe && outcome != NatsDeliveryOutcome.NoResponders && _subscription is not null && payload is not null)
            _subscription.Push(new NatsInboundResponse(payload, false, () => ValueTask.CompletedTask));

        return Task.FromResult(outcome);
    }

    /// <summary>Which stream captures the response subjects; none by default.</summary>
    public Func<CancellationToken, Task<NatsSubjectCapture?>>? CaptureAnswer { get; set; }

    /// <summary>The subjects <see cref="FindCapturingStreamAsync"/> was asked about.</summary>
    public readonly ConcurrentQueue<string> CaptureQuestions = new();

    public Task<NatsSubjectCapture?> FindCapturingStreamAsync(string subject, CancellationToken cancellationToken)
    {
        CaptureQuestions.Enqueue(subject);
        return CaptureAnswer is { } answer ? answer(cancellationToken) : Task.FromResult<NatsSubjectCapture?>(null);
    }

    private Action? _onReconnected;

    public IDisposable? WatchReconnects(Action onReconnected)
    {
        _onReconnected = onReconnected;
        return null;
    }

    /// <summary>Tells the channel that the connection has been replaced.</summary>
    public void ReportReconnect() => _onReconnected!();

    /// <summary>The drop callback the channel handed to the live subscription.</summary>
    private Action<int>? _onMessagesDropped;

    public async Task<INatsChannelSubscription> SubscribeAsync(string subject, Action<int> onMessagesDropped, CancellationToken cancellationToken)
    {
        SubscribedSubjects.Add(subject);
        SubscriptionLifetime = cancellationToken;
        _onMessagesDropped = onMessagesDropped;
        if (SubscribeBehavior is { } behavior)
            await behavior(cancellationToken);

        _subscription = new FakeSubscription(this, cancellationToken);
        return _subscription;
    }

    public async Task FlushAsync(CancellationToken cancellationToken)
    {
        FlushCount++;
        if (FlushBehavior is { } behavior)
            await behavior(cancellationToken);
    }

    /// <summary>Pushes a raw message (e.g. malformed JSON or a probe) into the live subscription.</summary>
    public void Push(string? payload, bool isProbe = false)
        => _subscription!.Push(new NatsInboundResponse(payload, isProbe, () => ValueTask.CompletedTask));

    public void PushWithReplyFailure(string? payload, Exception exception)
        => _subscription!.Push(new NatsInboundResponse(payload, IsProbe: false, () => throw exception));

    /// <summary>Pushes a message whose acknowledgement runs <paramref name="reply"/> (e.g. one that never completes).</summary>
    public void PushWithReply(string? payload, Func<ValueTask> reply)
        => _subscription!.Push(new NatsInboundResponse(payload, IsProbe: false, reply));

    /// <summary>Reports that the client dropped an inbound message with <paramref name="buffered"/> already queued (NATS.Net's MessageDropped).</summary>
    public void DropMessage(int buffered) => _onMessagesDropped!(buffered);

    /// <summary>Faults the live subscription's read loop with <paramref name="exception"/>.</summary>
    public void FailSubscription(Exception exception) => _subscription!.Fail(exception);

    /// <summary>Ends the live subscription without an error, as the client does when the application disposes its connection.</summary>
    public void EndSubscription() => _subscription!.End();

    /// <summary>Completes when the channel has read a subscription to its end.</summary>
    public TaskCompletionSource ReadToItsEnd { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

    private sealed class FakeSubscription : INatsChannelSubscription
    {
        private readonly FakeNatsResponseChannelClient _owner;
        private readonly Channel<NatsInboundResponse> _channel = Channel.CreateUnbounded<NatsInboundResponse>();

        public FakeSubscription(FakeNatsResponseChannelClient owner, CancellationToken lifetime)
        {
            _owner = owner;
            // Like the real adapter: the read ends GRACEFULLY when the lifetime token handed to
            // SubscribeAsync ends the subscription (the channel's backstop cancel when teardown
            // failed or hung). Completing the channel ends ReadAllAsync without throwing;
            // Fail(exception) still propagates because its faulted completion wins first.
            lifetime.Register(() => _channel.Writer.TryComplete());
        }

        public void Push(NatsInboundResponse message) => _channel.Writer.TryWrite(message);

        public void Fail(Exception exception) => _channel.Writer.TryComplete(exception);

        public void End() => _channel.Writer.TryComplete();

        public async IAsyncEnumerable<NatsInboundResponse> ReadAsync([EnumeratorCancellation] CancellationToken cancellationToken)
        {
            try
            {
                await foreach (var message in _channel.Reader.ReadAllAsync(cancellationToken).ConfigureAwait(false))
                    yield return message;
            }
            finally
            {
                _owner.ReadToItsEnd.TrySetResult();
            }
        }

        public ValueTask DisposeAsync()
        {
            Interlocked.Increment(ref _owner._subscriptionDisposeCount);
            _owner.SubscriptionDisposing?.Invoke();
            if (_owner.SubscriptionDisposeOverride is { } teardown)
                return teardown();

            _channel.Writer.TryComplete();
            return ValueTask.CompletedTask;
        }
    }
}

/// <summary>Records the ack/nak/term/in-progress verbs invoked on a single JetStream delivery.</summary>
internal sealed class RecordingDelivery
{
    private int _progresses;

    public int Acks { get; private set; }
    public int Terms { get; private set; }
    public readonly List<TimeSpan> Naks = new();

    /// <summary>In-progress (AckWait renewal) signals. Interlocked: the heartbeat runs on a background task.</summary>
    public int Progresses => Volatile.Read(ref _progresses);

    /// <summary>When set, every ACK attempt is recorded and then fails with this exception.</summary>
    public Exception? AckException { get; set; }

    /// <summary>When set, every NAK attempt is recorded and then fails with this exception.</summary>
    public Exception? NakException { get; set; }

    /// <summary>When set, every TERM attempt is recorded and then fails with this exception.</summary>
    public Exception? TermException { get; set; }

    /// <summary>When set, every in-progress attempt is recorded and then fails with this exception.</summary>
    public Exception? ProgressException { get; set; }

    /// <summary>
    /// When set, every in-progress attempt is recorded and then runs this instead (a heartbeat
    /// that stalls, honors or ignores its cancellation token, …). Takes precedence over
    /// <see cref="ProgressException"/>.
    /// </summary>
    public Func<CancellationToken, ValueTask>? ProgressBehavior { get; set; }

    public NatsJobDelivery Create(string payload, long numDelivered, string subject = "asyncresponse.transport.worker", IReadOnlyDictionary<string, string>? headers = null)
        => new(
            subject,
            payload,
            headers ?? new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase),
            numDelivered,
            () =>
            {
                Acks++;
                return AckException is null ? ValueTask.CompletedTask : ValueTask.FromException(AckException);
            },
            delay =>
            {
                Naks.Add(delay);
                return NakException is null ? ValueTask.CompletedTask : ValueTask.FromException(NakException);
            },
            () =>
            {
                Terms++;
                return TermException is null ? ValueTask.CompletedTask : ValueTask.FromException(TermException);
            })
        {
            ProgressAsync = cancellationToken =>
            {
                Interlocked.Increment(ref _progresses);
                if (ProgressBehavior is { } behavior)
                    return behavior(cancellationToken);
                return ProgressException is null ? ValueTask.CompletedTask : ValueTask.FromException(ProgressException);
            }
        };
}

/// <summary>Fake <see cref="INatsJetStreamTransport"/> recording topology/publish calls and yielding queued deliveries.</summary>
internal sealed class FakeNatsJetStreamTransport : INatsJetStreamTransport
{
    public readonly List<(string Stream, string Subject)> EnsuredStreams = new();
    public readonly List<(string Stream, string Durable)> EnsuredConsumers = new();
    public readonly List<(string Subject, string Payload, IReadOnlyDictionary<string, string>? Headers)> Published = new();

    /// <summary>Returns an exception to throw for a given (1-based) publish attempt, or null to succeed.</summary>
    public Func<int, Exception?>? PublishFailureForAttempt { get; set; }

    /// <summary>When set, every publish runs this first (one that gets no answer, …).</summary>
    public Func<CancellationToken, Task>? OnPublish { get; set; }

    /// <summary>When set, asked at every fetch; an exception it returns is thrown instead of fetching.</summary>
    public Func<Exception?>? FetchFailure { get; set; }

    /// <summary>What the "live" consumer says of how many unacknowledged messages it may have; null for a server that does not say.</summary>
    public long? LiveMaxAckPending { get; set; }

    public long? MaxAckPending(string stream, string durable) => LiveMaxAckPending;

    /// <summary>Returns an exception to throw for a given (1-based) EnsureConsumer attempt, or null to succeed.</summary>
    public Func<int, Exception?>? EnsureConsumerFailureForAttempt { get; set; }

    /// <summary>Returns an exception to throw for a given (1-based) EnsureStream attempt, or null to succeed.</summary>
    public Func<int, Exception?>? EnsureStreamFailureForAttempt { get; set; }

    private int _publishAttempts;
    private int _ensureConsumerAttempts;
    private int _ensureStreamAttempts;
    private readonly Channel<NatsJobDelivery> _deliveries = Channel.CreateUnbounded<NatsJobDelivery>();

    /// <summary>
    /// The <c>maxMessages</c> of every fetch, in order. How many messages a fetch asks for decides
    /// how many share one message's delivery-count fate, so it is observable here.
    /// </summary>
    public readonly ConcurrentQueue<int> FetchSizes = new();

    public Task EnsureStreamAsync(string stream, string subject, long? maxMessages, CancellationToken cancellationToken)
    {
        _ensureStreamAttempts++;
        var failure = EnsureStreamFailureForAttempt?.Invoke(_ensureStreamAttempts);
        if (failure is not null)
            throw failure;

        EnsuredStreams.Add((stream, subject));
        return Task.CompletedTask;
    }

    // Same bookkeeping as EnsureStreamAsync: the fake only records that provisioning happened;
    // the retention difference is the real adapter's concern.
    public Task EnsureDeadLetterStreamAsync(string stream, string subject, long? maxMessages, CancellationToken cancellationToken)
        => EnsureStreamAsync(stream, subject, maxMessages, cancellationToken);

    /// <summary>
    /// The ack wait the "live" consumer reports back from <see cref="EnsureConsumerAsync"/>; null
    /// answers with the configured one, as for a consumer the call created.
    /// </summary>
    public TimeSpan? LiveAckWait { get; set; }

    public Task<TimeSpan> EnsureConsumerAsync(string stream, string subject, string durable, TimeSpan ackWait, int maxDeliveryAttempts, CancellationToken cancellationToken)
    {
        _ensureConsumerAttempts++;
        var failure = EnsureConsumerFailureForAttempt?.Invoke(_ensureConsumerAttempts);
        if (failure is not null)
            throw failure;

        EnsuredConsumers.Add((stream, durable));
        return Task.FromResult(LiveAckWait ?? ackWait);
    }

    public async Task<string> PublishAsync(string subject, string payload, IReadOnlyDictionary<string, string>? headers, CancellationToken cancellationToken)
    {
        // Mirrors the real adapter, which forwards the token verbatim to the SDK: a cancelled
        // token aborts the publish instead of sending it.
        cancellationToken.ThrowIfCancellationRequested();

        _publishAttempts++;
        var failure = PublishFailureForAttempt?.Invoke(_publishAttempts);
        if (failure is not null)
            throw failure;

        if (OnPublish is { } publish)
            await publish(cancellationToken);

        Published.Add((subject, payload, headers));
        return _publishAttempts.ToString();
    }

    /// <summary>Immediate drain: yields only what is already queued, like a JetStream no-wait fetch.</summary>
    public async IAsyncEnumerable<NatsJobDelivery> FetchNoWaitAsync(string stream, string durable, int maxMessages, [EnumeratorCancellation] CancellationToken cancellationToken)
    {
        FetchSizes.Enqueue(maxMessages);
        if (FetchFailure?.Invoke() is { } failure)
            throw failure;

        for (var i = 0; i < maxMessages && _deliveries.Reader.TryRead(out var delivery); i++)
        {
            cancellationToken.ThrowIfCancellationRequested();
            await Task.Yield();
            yield return delivery;
        }
    }

    /// <summary>Completed when a long poll is ended by its caller's token (rather than expiring or delivering).</summary>
    public TaskCompletionSource LongPollCancelled { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

    /// <summary>Long poll: waits for the first delivery (or expiry/completion), then drains up to the batch.</summary>
    public async IAsyncEnumerable<NatsJobDelivery> FetchAsync(string stream, string durable, int maxMessages, TimeSpan expires, [EnumeratorCancellation] CancellationToken cancellationToken)
    {
        FetchSizes.Enqueue(maxMessages);
        if (FetchFailure?.Invoke() is { } failure)
            throw failure;

        using var expiry = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        expiry.CancelAfter(expires);
        for (var i = 0; i < maxMessages; i++)
        {
            NatsJobDelivery delivery;
            try
            {
                delivery = await _deliveries.Reader.ReadAsync(expiry.Token).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (!cancellationToken.IsCancellationRequested)
            {
                yield break; // the fetch expired empty — a real fetch completes without error
            }
            catch (OperationCanceledException)
            {
                LongPollCancelled.TrySetResult();
                throw;
            }
            catch (ChannelClosedException)
            {
                yield break; // CompleteDeliveries()
            }

            yield return delivery;
        }
    }

    public void EnqueueDelivery(NatsJobDelivery delivery) => _deliveries.Writer.TryWrite(delivery);
    public void CompleteDeliveries() => _deliveries.Writer.TryComplete();
}

/// <summary>A payload that does not override <see cref="IAsyncResponsePayload.OnRecovery"/>.</summary>
internal sealed class UnclassifiedNatsPayload : IAsyncResponsePayload
{
    public string? Message { get; set; }
}

/// <summary>Recovery-callback target resolved by the lost-subscriber dispatcher in channel tests.</summary>
internal interface INatsRecoverySpy
{
    Task ResumeAsync(OperationResult payload, string correlationId);
    Task FailAsync(Exception exception, string correlationId);
}

internal sealed class NatsRecoverySpy : INatsRecoverySpy
{
    public OperationResult? Resumed { get; private set; }
    public Exception? Failed { get; private set; }
    public string? CorrelationId { get; private set; }

    public Task ResumeAsync(OperationResult payload, string correlationId)
    {
        Resumed = payload;
        CorrelationId = correlationId;
        return Task.CompletedTask;
    }

    public Task FailAsync(Exception exception, string correlationId)
    {
        Failed = exception;
        CorrelationId = correlationId;
        return Task.CompletedTask;
    }
}

/// <summary>Records ingress calls so subscriber-service tests can assert routing without the real engine.</summary>
internal sealed class FakeAsyncResponseIngress : IAsyncResponseIngress
{
    private readonly object _gate = new();
    public List<string> WorkerMessages { get; } = new();
    public List<(string Json, string? CorrelationId)> ResponseMessages { get; } = new();

    public Task HandleResponseMessageAsync(string messageJson, string? correlationId = null)
    {
        lock (_gate)
            ResponseMessages.Add((messageJson, correlationId));
        return Task.CompletedTask;
    }

    public Task HandleWorkerMessageAsync(string messageJson)
    {
        lock (_gate)
            WorkerMessages.Add(messageJson);
        return Task.CompletedTask;
    }

    public int WorkerCount
    {
        get { lock (_gate) return WorkerMessages.Count; }
    }

    public int ResponseCount
    {
        get { lock (_gate) return ResponseMessages.Count; }
    }
}
