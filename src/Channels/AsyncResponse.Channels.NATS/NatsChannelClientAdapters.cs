using Microsoft.Extensions.Logging;
using NATS.Client.Core;
using NATS.Client.JetStream;
using NATS.Client.JetStream.Models;
using NATS.Client.KeyValueStore;
using NATS.Net;
using System.Collections.Concurrent;
using System.Runtime.CompilerServices;
using System.Text;
using System.Threading.Channels;

namespace AsyncResponse.Channels.NATS;

/// <summary>Outcome of a response publish/probe over NATS request/reply.</summary>
internal enum NatsDeliveryOutcome
{
    /// <summary>A waiter acknowledged the message — confirmed delivery / confirmed live subscriber.</summary>
    Replied,

    /// <summary>
    /// No ack arrived within the timeout. A publish reports this only once the server is known to
    /// have processed the message and still to have a subscriber for it, and treats it as delivered
    /// (usually a live subscriber whose ack was slow — but also one whose host died without closing
    /// its connection, see
    /// <see cref="NatsAsyncResponseChannelOptions.DeliveryConfirmationTimeout"/>); a probe reports
    /// it as unprobeable.
    /// </summary>
    NoReply,

    /// <summary>NATS reported no responders: nobody is subscribed, so the lost-subscriber fallback must run.</summary>
    NoResponders,

    /// <summary>
    /// No ack arrived, and this process's own connection dropped or stopped answering while the
    /// publish waited for one: the message may never have reached the server, so it has to be
    /// published again. Never reported for a probe.
    /// </summary>
    Unconfirmed
}

/// <summary>A response message received by a waiter, decoupled from the NATS client types for testability.</summary>
/// <param name="Payload">The raw JSON body, or <c>null</c> for an empty (e.g. probe) message.</param>
/// <param name="IsProbe">Whether the message is a liveness probe rather than a real response.</param>
/// <param name="ReplyAsync">Acknowledges receipt to the publisher (a no-op when the message has no reply subject).</param>
internal readonly record struct NatsInboundResponse(string? Payload, bool IsProbe, Func<ValueTask> ReplyAsync);

/// <summary>A live subscription to a correlation id's response subject.</summary>
internal interface INatsChannelSubscription : IAsyncDisposable
{
    /// <summary>Streams inbound response messages until the subscription is disposed or the token is cancelled.</summary>
    IAsyncEnumerable<NatsInboundResponse> ReadAsync(CancellationToken cancellationToken);
}

/// <summary>
/// Thin abstraction over the NATS Core operations the response channel needs. Confines the NATS.Net
/// API surface to one place so the channel logic is unit-testable against a fake/mock.
/// </summary>
internal interface INatsResponseChannelClient
{
    /// <summary>
    /// Publishes <paramref name="payload"/> to <paramref name="subject"/> as a request, returning
    /// whether any waiter was listening. A <paramref name="probe"/> request carries no payload and is
    /// answered by waiters without being treated as a response.
    /// </summary>
    Task<NatsDeliveryOutcome> RequestAsync(string subject, string? payload, bool probe, TimeSpan timeout, CancellationToken cancellationToken);

    /// <summary>
    /// Establishes a subscription to <paramref name="subject"/>; awaiting the result guarantees the
    /// subscription is registered. <paramref name="onMessagesDropped"/> is invoked — possibly many
    /// times, from the client's event loop — with the number of messages already buffered whenever
    /// the client drops an inbound message because the subscription's bounded buffer is full.
    /// </summary>
    Task<INatsChannelSubscription> SubscribeAsync(string subject, Action<int> onMessagesDropped, CancellationToken cancellationToken);

    /// <summary>Round-trips to the server so previously issued subscriptions are guaranteed processed before the caller proceeds.</summary>
    Task FlushAsync(CancellationToken cancellationToken);

    /// <summary>
    /// Invokes <paramref name="onReconnected"/> — from the client's event loop, or from the request
    /// whose answer was the first sign of it — each time the connection is re-established after a
    /// disconnection (never for the first connection), until the returned registration is
    /// disposed. Must not block. Carries a never-fires default (<c>null</c>) so
    /// out-of-package fakes keep compiling; the channel treats <c>null</c> as "no reconnects to report".
    /// </summary>
    IDisposable? WatchReconnects(Action onReconnected) => null;
}

/// <summary>Header marking a request as a liveness probe rather than a response payload.</summary>
internal static class NatsChannelHeaders
{
    public const string Probe = "AR-Probe";
}

/// <summary>
/// The minimal raw NATS operations the response channel cannot express through mockable interface
/// members: <c>RequestAsync</c> and <c>PingAsync</c> are NATS.Net extension methods, and a reply is a
/// Core publish. Isolating them here keeps <see cref="NatsResponseChannelClient"/> fully unit-testable;
/// only this tiny shim wraps the un-mockable network calls.
/// </summary>
internal interface INatsRawRequester
{
    /// <summary>Sends a request and awaits a reply, throwing <c>NatsNoRespondersException</c>/<c>NatsNoReplyException</c> on no responders / no timely reply.</summary>
    Task RequestAsync(string subject, string? payload, NatsHeaders? headers, TimeSpan timeout, CancellationToken cancellationToken);

    /// <summary>Establishes (and awaits registration of) a Core subscription to <paramref name="subject"/>.</summary>
    Task<INatsSub<string>> SubscribeAsync(string subject, CancellationToken cancellationToken);

    /// <summary>
    /// Routes the connection's MessageDropped events for <paramref name="subscription"/> to
    /// <paramref name="onDropped"/> (with the count already buffered) until the returned
    /// registration is disposed.
    /// </summary>
    IDisposable WatchDrops(INatsSub<string> subscription, Action<int> onDropped);

    /// <summary>Publishes an empty acknowledgement to <paramref name="replyTo"/>.</summary>
    ValueTask PublishReplyAsync(string replyTo, CancellationToken cancellationToken);

    /// <summary>
    /// Round-trips to the server (a ping) so everything sent before it is guaranteed processed.
    /// Only <paramref name="cancellationToken"/> cancels it; a connection lost before the answer is
    /// a <see cref="NatsException"/>.
    /// </summary>
    Task FlushAsync(CancellationToken cancellationToken);

    /// <summary>
    /// How the server described the connection in use, or the last one while the client is
    /// reconnecting: its id and client id together name that one connection
    /// (<see cref="NatsRawRequester.IsSameConnection"/>). <c>null</c> before the first connection,
    /// or when the server names none. Default: <c>null</c>.
    /// </summary>
    INatsServerInfo? CurrentConnection => null;

    /// <summary>How many times a replacement connection has been noticed. Default: <c>0</c>, never.</summary>
    int Reconnects => 0;

    /// <summary>See <see cref="INatsResponseChannelClient.WatchReconnects"/>. Never-fires default.</summary>
    IDisposable? WatchReconnects(Action onReconnected) => null;
}

/// <summary>
/// Production <see cref="INatsRawRequester"/> over a NATS <see cref="INatsConnection"/>. Disposing
/// it unhooks its event handlers from the application-owned connection, which can outlive the
/// container (and be shared by several).
/// </summary>
internal sealed class NatsRawRequester : INatsRawRequester, IDisposable
{
    private readonly INatsConnection _connection;

    // One connection-wide MessageDropped handler routing to the watched subscription, not one
    // handler per waiter: a multicast event copies its whole invocation list on every add/remove.
    private readonly ConcurrentDictionary<object, Action<int>> _dropWatchers = new(ReferenceEqualityComparer.Instance);

    // Reconnect watchers, and the last connection on record. A new connection is noticed by
    // whichever comes first: the client's ConnectionOpened event, or an answer on it (any answer, so
    // that a first connection that was used at all is on record when it is replaced). The event
    // alone can come too late to judge an answer by: NATS.Net runs every connection event through
    // one loop that awaits each handler in turn, so an application handler that awaits anything
    // holds this one back, possibly until the next connection is up. It is raised for the first
    // connection too, hence the flag.
    private readonly ConcurrentDictionary<object, Action> _reconnectWatchers = new(ReferenceEqualityComparer.Instance);
    private readonly object _connectionGate = new();
    private INatsServerInfo? _knownConnection;
    private int _reconnects;
    private int _disconnectedSinceOpen;

    // Whether the watchers were told of the connection on record. They are not told of the first one,
    // yet it can be a replacement: nothing was answered on the one before, and that one's event came
    // late. The replacement's own event tells them then.
    private bool _knownConnectionReported;

    public NatsRawRequester(INatsConnection connection)
    {
        _connection = connection;
        // Known already when the application has used its connection before: the next one is a
        // reconnect, also when that connection is down right now and its event is long past.
        _knownConnection = CurrentConnection;
        _connection.MessageDropped += OnMessageDroppedAsync;
        _connection.ConnectionDisconnected += OnConnectionDisconnectedAsync;
        _connection.ConnectionOpened += OnConnectionOpenedAsync;
    }

    /// <summary>Runs the RequestAsync operation.</summary>
    public async Task RequestAsync(string subject, string? payload, NatsHeaders? headers, TimeSpan timeout, CancellationToken cancellationToken)
    {
        try
        {
            _ = await _connection.RequestAsync<string?, string>(
                subject,
                payload,
                headers: headers,
                // Pinned per call: the channel's lost-subscriber routing and liveness probe both rest on
                // a no-responders 503 THROWING. Left unset, that follows the app-supplied connection's
                // RequestReplyMode, and once the application sets Direct explicitly the sentinel arrives
                // as an ordinary (discarded) reply — a dead subject then looks answered and the response
                // is dropped.
                replyOpts: new NatsSubOpts { Timeout = timeout, ThrowIfNoResponders = true },
                cancellationToken: cancellationToken).ConfigureAwait(false);
        }
        catch (NatsNoRespondersException)
        {
            // Before the caller judges the answer: on a connection that only just replaced another
            // one it is no proof that nobody is left.
            NoteConnection(reopened: false);
            throw;
        }

        NoteConnection(reopened: false);
    }

    /// <summary>Runs the SubscribeAsync operation.</summary>
    public async Task<INatsSub<string>> SubscribeAsync(string subject, CancellationToken cancellationToken)
        => await _connection.SubscribeCoreAsync<string>(subject, cancellationToken: cancellationToken).ConfigureAwait(false);

    /// <summary>Publishes the supplied message.</summary>
    public ValueTask PublishReplyAsync(string replyTo, CancellationToken cancellationToken)
        => _connection.PublishAsync(replyTo, string.Empty, cancellationToken: cancellationToken);

    /// <summary>Runs the FlushAsync operation.</summary>
    public async Task FlushAsync(CancellationToken cancellationToken)
    {
        try
        {
            await _connection.PingAsync(cancellationToken).ConfigureAwait(false);
        }
        catch (OperationCanceledException ex) when (!cancellationToken.IsCancellationRequested)
        {
            // The client cancels a pending PING when its connection drops. Nobody asked for that,
            // and a caller that takes a cancellation for its own ("the client went away") hides a
            // broker outage behind it.
            throw new NatsException("The NATS connection was lost before the server answered a PING.", ex);
        }

        NoteConnection(reopened: false);
    }

    // The client replaces ServerInfo before it reports a new connection open, so whoever holds an
    // answer from that connection reads that connection's name. nats-server numbers clients from 1.
    /// <inheritdoc />
    public INatsServerInfo? CurrentConnection
        => _connection.ServerInfo is { ClientId: not 0 } info ? info : null;

    /// <summary>
    /// Whether both descriptions name one connection. Compared by ids, not by reference: the server
    /// re-sends its description on a live connection whenever the cluster changes.
    /// </summary>
    internal static bool IsSameConnection(INatsServerInfo? left, INatsServerInfo? right)
        => left is not null
            && right is not null
            && left.ClientId == right.ClientId
            && string.Equals(left.Id, right.Id, StringComparison.Ordinal);

    /// <inheritdoc />
    public int Reconnects => Volatile.Read(ref _reconnects);

    /// <summary>
    /// Puts the connection in use on record and, once per connection, tells the reconnect watchers
    /// if it replaced an earlier one: the one on record before, or one that
    /// <paramref name="reopened"/> — what the client's events say — tells of. The events decide
    /// alone when the server does not name its connections.
    /// </summary>
    private void NoteConnection(bool reopened)
    {
        if (!reopened && (CurrentConnection is not { } seen || IsSameConnection(Volatile.Read(ref _knownConnection), seen)))
            return;

        lock (_connectionGate)
        {
            var current = CurrentConnection;
            if (current is not null && IsSameConnection(_knownConnection, current) && (_knownConnectionReported || !reopened))
                return; // the other source was first

            // Nobody else is reconnecting while this is the first connection.
            var replaced = reopened || _knownConnection is not null;
            if (replaced)
            {
                Volatile.Write(ref _reconnects, _reconnects + 1);
                foreach (var onReconnected in _reconnectWatchers.Values)
                {
                    try
                    {
                        onReconnected();
                    }
                    catch
                    {
                        // Never let a watcher's reaction fail a request or the connection's shared event loop.
                    }
                }
            }

            // Last: an answer that finds its connection known must find the watchers told.
            if (current is not null)
            {
                _knownConnectionReported = replaced;
                Volatile.Write(ref _knownConnection, current);
            }
        }
    }

    /// <inheritdoc />
    public IDisposable WatchDrops(INatsSub<string> subscription, Action<int> onDropped)
    {
        _dropWatchers[subscription] = onDropped;
        return new DropWatch(_dropWatchers, subscription);
    }

    // NATS.Net raises this for every message a subscription's bounded buffer could not admit
    // (DropNewest by default: SubPendingChannelCapacity, 16,384). The subscription is the NatsSub
    // SubscribeCoreAsync returned, so a reference lookup finds the waiter it belongs to.
    private ValueTask OnMessageDroppedAsync(object? sender, NatsMessageDroppedEventArgs args)
    {
        if (_dropWatchers.TryGetValue(args.Subscription, out var onDropped))
        {
            try
            {
                onDropped(args.Pending);
            }
            catch
            {
                // Never let a waiter's reaction fail the connection's shared event loop.
            }
        }

        return ValueTask.CompletedTask;
    }

    /// <inheritdoc />
    public IDisposable? WatchReconnects(Action onReconnected)
    {
        var key = new object();
        _reconnectWatchers[key] = onReconnected;
        return new ReconnectWatch(_reconnectWatchers, key);
    }

    private ValueTask OnConnectionDisconnectedAsync(object? sender, NatsEventArgs args)
    {
        Volatile.Write(ref _disconnectedSinceOpen, 1);
        return ValueTask.CompletedTask;
    }

    private ValueTask OnConnectionOpenedAsync(object? sender, NatsEventArgs args)
    {
        NoteConnection(reopened: Interlocked.Exchange(ref _disconnectedSinceOpen, 0) != 0);
        return ValueTask.CompletedTask;
    }

    /// <inheritdoc />
    public void Dispose()
    {
        _connection.MessageDropped -= OnMessageDroppedAsync;
        _connection.ConnectionDisconnected -= OnConnectionDisconnectedAsync;
        _connection.ConnectionOpened -= OnConnectionOpenedAsync;
    }

    private sealed class DropWatch(ConcurrentDictionary<object, Action<int>> watchers, object subscription) : IDisposable
    {
        public void Dispose() => watchers.TryRemove(subscription, out _);
    }

    private sealed class ReconnectWatch(ConcurrentDictionary<object, Action> watchers, object key) : IDisposable
    {
        public void Dispose() => watchers.TryRemove(key, out _);
    }
}

/// <summary>
/// Production <see cref="INatsResponseChannelClient"/>: maps NATS request/reply outcomes and wraps Core
/// subscriptions, delegating the raw (un-mockable) calls to an <see cref="INatsRawRequester"/>.
/// </summary>
internal sealed class NatsResponseChannelClient(INatsRawRequester _raw) : INatsResponseChannelClient, IDisposable
{
    /// <summary>
    /// Releases the requester's hook on the connection. The container calls it when it disposes
    /// the singleton it built; the connection itself belongs to the application.
    /// </summary>
    public void Dispose() => (_raw as IDisposable)?.Dispose();

    /// <summary>
    /// Longest extra wait for an unacknowledged publish, its ping and its presence probe together
    /// (<see cref="JudgeUnacknowledgedAsync"/>). Each takes one round trip; the whole of it goes to a
    /// dead connection, or to a subscriber too busy to answer. Not derived from the publish's own
    /// timeout, which may be set shorter than a round trip.
    /// </summary>
    internal TimeSpan ConnectionCheckTimeout { get; init; } = TimeSpan.FromSeconds(2);

    /// <summary>Runs the RequestAsync operation.</summary>
    public async Task<NatsDeliveryOutcome> RequestAsync(string subject, string? payload, bool probe, TimeSpan timeout, CancellationToken cancellationToken)
    {
        var sentOn = _raw.CurrentConnection;
        var reconnects = _raw.Reconnects;

        try
        {
            await _raw.RequestAsync(subject, payload, probe ? ProbeHeaders() : null, timeout, cancellationToken).ConfigureAwait(false);
            return NatsDeliveryOutcome.Replied;
        }
        catch (NatsNoRespondersException)
        {
            // The definitive "nobody is listening" signal — the server answered immediately because no
            // subscription has interest in the subject.
            return NatsDeliveryOutcome.NoResponders;
        }
        catch (NatsNoReplyException)
        {
            // Nothing came back within the timeout. That leaves a probe with "unknown"; for a publish
            // it takes a closer look, because the client reports the same for a message that no
            // subscriber ever saw.
            return probe
                ? NatsDeliveryOutcome.NoReply
                : await JudgeUnacknowledgedAsync(subject, sentOn, reconnects, cancellationToken).ConfigureAwait(false);
        }
        catch (NatsPayloadTooLargeException ex)
        {
            // The client refuses a message above the server's max_payload (1 MiB by default) before
            // sending it — deterministically, on every attempt. As a NatsException it looked like a
            // transient connection error, so the ingress ran its whole retry ladder for a response
            // that can never be delivered on this channel before escalating it. InvalidDataException
            // is the ingress's "unprocessable, escalate now" signal. The message carries sizes only.
            throw new InvalidDataException(
                $"The response for subject '{subject}' exceeds the NATS server's max_payload and cannot be delivered over the NATS channel: {ex.Message}",
                ex);
        }
    }

    private static NatsHeaders ProbeHeaders() => new() { [NatsChannelHeaders.Probe] = "1" };

    /// <summary>
    /// What became of a publish that nobody acknowledged in time. The silence itself says little: the
    /// client neither resends what a lost connection took with it nor fails the request waiting for
    /// it, a connection that died without a word looks open until the client's own keep-alive
    /// notices, minutes later, and a "no responders" that arrives after the timeout is not heard. So
    /// two questions, within <see cref="ConnectionCheckTimeout"/> together:
    /// <list type="number">
    /// <item><description>Did the server get the message? The connection it went out on must still be
    /// the current one, and must answer a PING: the server handles what one connection sends in
    /// order, so its PONG comes after it processed the message.</description></item>
    /// <item><description>Did the message have a subscriber? A presence probe asks for the "no
    /// responders" that may have gone unheard. One that is met with silence again is a subscriber
    /// too busy to answer, or one whose host died without closing its connection, whose subscription
    /// the server keeps until its ping timeout; both count as delivered.</description></item>
    /// </list>
    /// </summary>
    private async Task<NatsDeliveryOutcome> JudgeUnacknowledgedAsync(string subject, INatsServerInfo? sentOn, int reconnects, CancellationToken cancellationToken)
    {
        // sentOn is null for the publish that opened the client's first connection, and always when
        // the server names none. The connection that is up now must then be the one to answer, and no
        // reconnect may have been noticed since the publish; a replacement that nobody noticed, of a
        // first connection that nothing was answered on, goes undetected.
        var connection = sentOn ?? _raw.CurrentConnection;
        if (WasReplaced())
            return NatsDeliveryOutcome.Unconfirmed;

        using var bound = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        bound.CancelAfter(ConnectionCheckTimeout);
        try
        {
            await _raw.FlushAsync(bound.Token).ConfigureAwait(false);
        }
        catch (Exception) when (!cancellationToken.IsCancellationRequested)
        {
            return NatsDeliveryOutcome.Unconfirmed;
        }

        if (WasReplaced())
            return NatsDeliveryOutcome.Unconfirmed; // the PONG is a replacement connection's

        try
        {
            await _raw.RequestAsync(subject, payload: null, ProbeHeaders(), ConnectionCheckTimeout, bound.Token).ConfigureAwait(false);
            return NatsDeliveryOutcome.NoReply;
        }
        catch (NatsNoRespondersException)
        {
            return NatsDeliveryOutcome.NoResponders;
        }
        catch (NatsNoReplyException)
        {
            return NatsDeliveryOutcome.NoReply;
        }
        catch (Exception) when (!cancellationToken.IsCancellationRequested)
        {
            // The bound lapsed in silence, or the connection failed after all and leaves the question open.
            return bound.IsCancellationRequested ? NatsDeliveryOutcome.NoReply : NatsDeliveryOutcome.Unconfirmed;
        }

        bool WasReplaced()
            => (sentOn is null && _raw.Reconnects != reconnects)
                || (connection is not null && !NatsRawRequester.IsSameConnection(connection, _raw.CurrentConnection));
    }

    /// <summary>Runs the SubscribeAsync operation.</summary>
    public async Task<INatsChannelSubscription> SubscribeAsync(string subject, Action<int> onMessagesDropped, CancellationToken cancellationToken)
    {
        var subscription = await _raw.SubscribeAsync(subject, cancellationToken).ConfigureAwait(false);
        return new NatsChannelSubscription(subscription, _raw, _raw.WatchDrops(subscription, onMessagesDropped));
    }

    /// <summary>Runs the FlushAsync operation.</summary>
    public Task FlushAsync(CancellationToken cancellationToken) => _raw.FlushAsync(cancellationToken);

    /// <inheritdoc />
    public IDisposable? WatchReconnects(Action onReconnected) => _raw.WatchReconnects(onReconnected);

    private sealed class NatsChannelSubscription(INatsSub<string> _subscription, INatsRawRequester _raw, IDisposable? _dropWatch) : INatsChannelSubscription
    {
        /// <summary>Runs the ReadAsync operation.</summary>
        public async IAsyncEnumerable<NatsInboundResponse> ReadAsync([EnumeratorCancellation] CancellationToken cancellationToken)
        {
            try
            {
                await foreach (var message in _subscription.Msgs.ReadAllAsync(cancellationToken).ConfigureAwait(false))
                {
                    var isProbe = message.Headers is { } headers
                        && headers.TryGetValue(NatsChannelHeaders.Probe, out var marker)
                        && marker == "1";

                    var replyTo = message.ReplyTo;
                    ValueTask Reply()
                        => string.IsNullOrEmpty(replyTo)
                            ? ValueTask.CompletedTask
                            : _raw.PublishReplyAsync(replyTo, CancellationToken.None);

                    yield return new NatsInboundResponse(message.Data, isProbe, Reply);
                }
            }
            finally
            {
                // The stream ended (disposed, or ended by its lifetime token when teardown did not
                // complete): nothing is left to report a drop to.
                _dropWatch?.Dispose();
            }
        }

        /// <summary>Releases resources held by this instance.</summary>
        public ValueTask DisposeAsync()
        {
            _dropWatch?.Dispose();
            return _subscription.DisposeAsync();
        }
    }
}

/// <summary>
/// Thin abstraction over the NATS JetStream Key-Value operations the recovery store needs, confining
/// the NATS.Net API surface to one place so the recovery store is unit-testable against a fake/mock.
/// The backing bucket is created lazily on first use.
/// </summary>
internal interface INatsKvStore
{
    /// <summary>Creates <paramref name="key"/> only when absent; <c>false</c> when it already exists. Any other failure throws.</summary>
    Task<bool> TryCreateAsync(string key, string value, CancellationToken cancellationToken);

    /// <summary>Replaces <paramref name="key"/> only while its revision still equals <paramref name="expectedRevision"/>; <c>false</c> on a conflict. Any other failure throws.</summary>
    Task<bool> TryUpdateAsync(string key, string value, ulong expectedRevision, CancellationToken cancellationToken);

    /// <summary>Returns the stored entry (value plus revision) for <paramref name="key"/>, or <c>null</c> when absent or deleted.</summary>
    Task<NatsKvEntry?> GetAsync(string key, CancellationToken cancellationToken);

    /// <summary>Deletes <paramref name="key"/> only while its revision still equals <paramref name="expectedRevision"/>; <c>false</c> on a conflict.</summary>
    Task<bool> TryDeleteAsync(string key, ulong expectedRevision, CancellationToken cancellationToken);

    /// <summary>Streams the live (non-deleted) keys in the bucket.</summary>
    IAsyncEnumerable<string> GetKeysAsync(CancellationToken cancellationToken);

    /// <summary>
    /// Removes the delete markers older than <paramref name="olderThan"/> that removals left in the
    /// bucket, returning how many messages were purged. Never removes a value written after a marker.
    /// </summary>
    Task<long> PurgeDeleteMarkersAsync(TimeSpan olderThan, CancellationToken cancellationToken);
}

/// <summary>A stored value together with the KV revision it was read at, for optimistic conditional writes.</summary>
internal readonly record struct NatsKvEntry(string Value, ulong Revision);

/// <summary>
/// Production <see cref="INatsKvStore"/> over a NATS JetStream Key-Value bucket. The bucket
/// (<c>{RecoveryBucket}</c>, backed by stream <c>KV_{RecoveryBucket}</c>) is created on first use,
/// when it does not exist yet, with a <c>MaxAge</c> ceiling equal to
/// <see cref="AsyncResponseChannelOptions.RecoveryStateExpiry"/>; an existing bucket is used as it is.
/// </summary>
internal sealed class NatsKvStoreAdapter(INatsKVContext _kvContext, NatsAsyncResponseChannelOptions _options, ILogger? _logger = null) : INatsKvStore
{
    // JetStream ApiError.ErrCode for "stream name already in use with a different configuration".
    private const int StreamNameInUseErrCode = 10058;

    private readonly SemaphoreSlim _initGate = new(1, 1);
    private INatsKVStore? _store;
    private INatsJSStream? _stream;

    /// <summary>
    /// Creates <paramref name="key"/> only when absent: a revision-0 conditional write, made here
    /// rather than through NATS.Net's TryCreateAsync. The SDK's create answers ANY failure of its
    /// revision-0 write by re-reading the key and returning the read's outcome, so a real
    /// JetStream rejection — a value over the bucket's max value size, a full bucket with
    /// discard-new, a permission error — came back as "key not found" and was read as a
    /// conflict: the save re-read and retried until it gave up with no cause attached.
    /// </summary>
    public async Task<bool> TryCreateAsync(string key, string value, CancellationToken cancellationToken)
    {
        var store = await GetStoreAsync(cancellationToken).ConfigureAwait(false);
        var created = await store.TryUpdateAsync(key, value, revision: 0, cancellationToken: cancellationToken).ConfigureAwait(false);
        if (created.Success)
            return true;
        if (created.Error is not NatsKVWrongLastRevisionException)
            throw created.Error;

        // The key's subject already has a last revision: a live value (the conflict), or the
        // delete marker a removal left behind, which — as the SDK's create does — is written over
        // at the marker's own revision. Read from the leader (see ReadLatestAsync): a replica
        // lagging behind the conflict would report "not found" and the save would retry blind.
        var current = await ReadLatestAsync(key, cancellationToken).ConfigureAwait(false);
        if (current.Deleted)
            return ConditionalWriteSucceeded(await store.TryUpdateAsync(key, value, current.Revision, cancellationToken: cancellationToken).ConfigureAwait(false));

        // A live value is the conflict; nothing at all means the key was purged between the write
        // and the read — a conflict the caller's re-read resolves.
        return false;
    }

    /// <summary>Runs the TryUpdateAsync operation.</summary>
    public async Task<bool> TryUpdateAsync(string key, string value, ulong expectedRevision, CancellationToken cancellationToken)
    {
        var store = await GetStoreAsync(cancellationToken).ConfigureAwait(false);
        return ConditionalWriteSucceeded(
            await store.TryUpdateAsync(key, value, expectedRevision, cancellationToken: cancellationToken).ConfigureAwait(false));
    }

    /// <summary>
    /// Only a revision mismatch is a conflict (<c>false</c>). NATS.Net returns every other failure
    /// of a conditional write inside the result as well — a server rejection, no stream response,
    /// a connection error — and collapsing those to <c>false</c> made a real JetStream error look
    /// like a lost optimistic race, retried as one and reported with no cause.
    /// </summary>
    private static bool ConditionalWriteSucceeded(NatsResult<ulong> result)
    {
        if (result.Success)
            return true;
        if (result.Error is NatsKVWrongLastRevisionException)
            return false;

        throw result.Error;
    }

    /// <summary>
    /// The key's current entry, read from the bucket stream's leader (see
    /// <see cref="ReadLatestAsync"/>); <c>null</c> when the key has no message or its latest
    /// message is a delete or purge marker.
    /// </summary>
    public async Task<NatsKvEntry?> GetAsync(string key, CancellationToken cancellationToken)
    {
        var latest = await ReadLatestAsync(key, cancellationToken).ConfigureAwait(false);
        return latest.Value is { } value ? new NatsKvEntry(value, latest.Revision) : null;
    }

    // JetStream ApiError.ErrCode for "no message found" — the subject has no message at all.
    private const int NoMessageFoundErrCode = 10037;

    private const string OperationHeader = "KV-Operation";
    private const string MarkerReasonHeader = "Nats-Marker-Reason";

    /// <summary>
    /// The latest message on the key's subject, fetched with JetStream's message-get API
    /// (<c>$JS.API.STREAM.MSG.GET</c>), which only the stream's leader answers.
    /// <para>
    /// Not NATS.Net's <c>GetEntryAsync</c>: the client creates every KV stream with
    /// <c>AllowDirect</c> and reads it with Direct Get, which ANY replica of a replicated bucket
    /// may answer — including a follower that has not applied a write the leader already
    /// acknowledged. Recovery reads decide whether a delivery is acknowledged: a follower that
    /// had not seen a registration yet answered "absent", the dispatcher found no callback to run,
    /// and the transport acknowledged the response while the registration stayed armed with no
    /// payload left to deliver. Every read here is current or it fails, and a failure propagates,
    /// so the delivery stays retryable. The client's reading of the entry is kept: its revision is
    /// the message's stream sequence, and a <c>KV-Operation</c> of <c>DEL</c> or <c>PURGE</c> — or,
    /// without one, a server <c>Nats-Marker-Reason</c> — marks the key deleted.
    /// </para>
    /// </summary>
    private async Task<LatestEntry> ReadLatestAsync(string key, CancellationToken cancellationToken)
    {
        var stream = await GetStreamAsync(cancellationToken).ConfigureAwait(false);
        StreamMsgGetResponse response;
        try
        {
            response = await stream.GetAsync(
                new StreamMsgGetRequest { LastBySubj = "$KV." + _options.RecoveryBucket + "." + key },
                cancellationToken).ConfigureAwait(false);
        }
        catch (NatsJSApiException ex) when (ex.Error.ErrCode == NoMessageFoundErrCode)
        {
            return default;
        }

        var message = response.Message;
        return IsDeleteMarker(message.Hdrs)
            ? new LatestEntry(null, message.Seq, Deleted: true)
            : new LatestEntry(Encoding.UTF8.GetString(message.Data.Span), message.Seq, Deleted: false);
    }

    /// <summary>
    /// Whether the headers of a stored message (base64 of the raw <c>NATS/1.0</c> header block, as
    /// the message-get API returns them) mark a KV delete — interpreted as NATS.Net interprets a
    /// Direct Get's headers. A marker this build cannot interpret (an unknown value, or a
    /// <c>KV-Operation</c> header repeated, which the client rejects too) throws rather than
    /// reading as a value or as absence.
    /// </summary>
    internal static bool IsDeleteMarker(string? encodedHeaders)
    {
        if (string.IsNullOrEmpty(encodedHeaders))
            return false;

        string? operation = null;
        string? markerReason = null;
        var block = Encoding.UTF8.GetString(Convert.FromBase64String(encodedHeaders));
        foreach (var line in block.Split("\r\n").Skip(1))
        {
            var colon = line.IndexOf(':');
            if (colon <= 0)
                continue;

            var name = line.AsSpan(0, colon).Trim();
            if (name.Equals(OperationHeader, StringComparison.OrdinalIgnoreCase))
            {
                if (operation is not null)
                    throw new InvalidOperationException($"The NATS KV entry carries more than one {OperationHeader} header.");

                operation = line[(colon + 1)..].Trim();
            }
            else if (name.Equals(MarkerReasonHeader, StringComparison.OrdinalIgnoreCase))
                markerReason = line[(colon + 1)..].Trim();
        }

        if (operation is not null)
        {
            if (operation.Equals("DEL", StringComparison.OrdinalIgnoreCase) || operation.Equals("PURGE", StringComparison.OrdinalIgnoreCase))
                return true;
            if (operation.Equals("PUT", StringComparison.OrdinalIgnoreCase))
                return false;

            throw new InvalidOperationException($"The NATS KV entry carries an unknown {OperationHeader} header value '{DiagnosticText.EscapedExcerpt(operation, 64)}'.");
        }

        if (markerReason is not null)
        {
            if (markerReason is "MaxAge" or "Purge" or "Remove")
                return true;

            throw new InvalidOperationException($"The NATS KV entry carries an unknown {MarkerReasonHeader} header value '{DiagnosticText.EscapedExcerpt(markerReason, 64)}'.");
        }

        return false;
    }

    /// <summary>
    /// A key's latest message: a value (<see cref="Value"/> set), a delete marker
    /// (<see cref="Deleted"/>) — both at the message's revision — or neither (no message at all).
    /// </summary>
    private readonly record struct LatestEntry(string? Value, ulong Revision, bool Deleted);

    /// <summary>Runs the TryDeleteAsync operation.</summary>
    public async Task<bool> TryDeleteAsync(string key, ulong expectedRevision, CancellationToken cancellationToken)
    {
        var store = await GetStoreAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            await store.DeleteAsync(
                key,
                new NatsKVDeleteOpts { Revision = expectedRevision },
                cancellationToken: cancellationToken).ConfigureAwait(false);
            return true;
        }
        catch (NatsKVWrongLastRevisionException)
        {
            return false;
        }
        catch (NatsKVKeyNotFoundException)
        {
            return false;
        }
        catch (NatsKVKeyDeletedException)
        {
            return false;
        }
    }

    /// <summary>Runs the GetKeysAsync operation.</summary>
    public async IAsyncEnumerable<string> GetKeysAsync([EnumeratorCancellation] CancellationToken cancellationToken)
    {
        var store = await GetStoreAsync(cancellationToken).ConfigureAwait(false);
        await foreach (var key in store.GetKeysAsync(cancellationToken: cancellationToken).ConfigureAwait(false))
            yield return key;
    }

    /// <summary>
    /// Bounded number of marker purges in flight at once: one JetStream round trip each, so a
    /// serial pass over a busy bucket's markers would take many times longer than it needs to.
    /// </summary>
    private const int MarkerPurgeConcurrency = 8;

    /// <summary>
    /// Removing a key's last registration writes a KV delete marker, and with <c>History = 1</c>
    /// that marker stays until the bucket's <c>MaxAge</c> — so storage, server subject state and
    /// every watchdog scan (which walks the markers too) grew with throughput × RecoveryStateExpiry.
    /// Each marker is purged with a SEQUENCE-bounded subject purge: only the marker and anything
    /// older on its subject go, so a registration a waiter wrote under the same key after the marker
    /// always survives. (NATS.Net's own PurgeDeletesAsync purges the whole subject, which races with
    /// exactly that re-registration, and collects every marker into memory before purging any.)
    /// </summary>
    public async Task<long> PurgeDeleteMarkersAsync(TimeSpan olderThan, CancellationToken cancellationToken)
    {
        var store = await GetStoreAsync(cancellationToken).ConfigureAwait(false);
        var stream = "KV_" + _options.RecoveryBucket;
        var subjectPrefix = "$KV." + _options.RecoveryBucket + ".";
        // Marker timestamps are the server's; the threshold dwarfs any clock skew between the two.
        var cutoff = DateTimeOffset.UtcNow - olderThan;
        long purged = 0;

        await Parallel.ForEachAsync(
            StaleDeleteMarkersAsync(store, cutoff, cancellationToken),
            new ParallelOptions { MaxDegreeOfParallelism = MarkerPurgeConcurrency, CancellationToken = cancellationToken },
            async (marker, token) =>
            {
                var response = await _kvContext.JetStreamContext.PurgeStreamAsync(
                    stream,
                    new StreamPurgeRequest { Filter = subjectPrefix + marker.Key, Seq = marker.Revision + 1 },
                    token).ConfigureAwait(false);
                Interlocked.Add(ref purged, response.Purged);
            }).ConfigureAwait(false);

        return purged;
    }

    /// <summary>
    /// The markers in a point-in-time snapshot of the bucket (the latest entry per key, metadata
    /// only), older than <paramref name="cutoff"/>. Ends once the snapshot is exhausted instead of
    /// watching for later updates.
    /// </summary>
    private static async IAsyncEnumerable<(string Key, ulong Revision)> StaleDeleteMarkersAsync(
        INatsKVStore store,
        DateTimeOffset cutoff,
        [EnumeratorCancellation] CancellationToken cancellationToken)
    {
        var opts = new NatsKVWatchOpts { MetaOnly = true, IgnoreDeletes = false, OnNoData = static _ => new ValueTask<bool>(true) };
        await foreach (var entry in store.WatchAsync<int>(opts: opts, cancellationToken: cancellationToken).ConfigureAwait(false))
        {
            if (entry.Operation is NatsKVOperation.Del or NatsKVOperation.Purge && entry.Created <= cutoff)
                yield return (entry.Key, entry.Revision);

            if (entry.Delta == 0)
                yield break;
        }
    }

    private async ValueTask<INatsKVStore> GetStoreAsync(CancellationToken cancellationToken)
    {
        if (_store is not null)
            return _store;

        await _initGate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            _store ??= await OpenOrCreateStoreAsync(cancellationToken).ConfigureAwait(false);
        }
        finally
        {
            _initGate.Release();
        }

        return _store;
    }

    /// <summary>
    /// The bucket's backing stream (<c>KV_{RecoveryBucket}</c>), for the leader-served reads of
    /// <see cref="ReadLatestAsync"/>. Resolved after the bucket is opened or created, and only once
    /// that succeeded: a failed lookup is retried by the next read.
    /// </summary>
    private async ValueTask<INatsJSStream> GetStreamAsync(CancellationToken cancellationToken)
    {
        if (_stream is not null)
            return _stream;

        await GetStoreAsync(cancellationToken).ConfigureAwait(false);
        await _initGate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            _stream ??= await _kvContext.JetStreamContext.GetStreamAsync("KV_" + _options.RecoveryBucket, cancellationToken: cancellationToken).ConfigureAwait(false);
        }
        finally
        {
            _initGate.Release();
        }

        return _stream;
    }

    /// <summary>
    /// Opens the recovery bucket, creating it only when it does not exist. A create-only
    /// <c>CreateStoreAsync</c> ran on every first use, and JetStream answers a create whose
    /// configuration differs from the live bucket with 10058 "stream name already in use with a
    /// different configuration" — so raising <see cref="AsyncResponseChannelOptions.RecoveryStateExpiry"/>
    /// or <see cref="NatsAsyncResponseChannelOptions.RecoveryBucketReplicas"/>, or an operator
    /// pre-creating the bucket with its own replica count, failed every save and every
    /// lost-subscriber read: a full channel outage after a routine configuration change. An
    /// existing bucket is used as it is; drift that matters is reported, never overwritten (the
    /// transport's streams follow the same rule).
    /// </summary>
    private async Task<INatsKVStore> OpenOrCreateStoreAsync(CancellationToken cancellationToken)
    {
        var existing = await TryGetStoreAsync(cancellationToken).ConfigureAwait(false);
        if (existing is null)
        {
            try
            {
                // Creating with a configuration identical to the live one is a JetStream no-op, so
                // replicas of one deployment racing here all succeed.
                return await _kvContext.CreateStoreAsync(
                    new NatsKVConfig(_options.RecoveryBucket)
                    {
                        MaxAge = _options.RecoveryStateExpiry,
                        History = 1,
                        NumberOfReplicas = _options.RecoveryBucketReplicas
                    },
                    cancellationToken).ConfigureAwait(false);
            }
            catch (NatsJSApiException ex) when (ex.Error.ErrCode == StreamNameInUseErrCode)
            {
                // A peer configured differently (mid-rollout) won the creation race: from here on
                // it is an existing bucket like any other.
                existing = await TryGetStoreAsync(cancellationToken).ConfigureAwait(false);
                if (existing is null)
                    throw;
            }
        }

        await ReportDriftAsync(existing, cancellationToken).ConfigureAwait(false);
        return existing;
    }

    private async Task<INatsKVStore?> TryGetStoreAsync(CancellationToken cancellationToken)
    {
        try
        {
            return await _kvContext.GetStoreAsync(_options.RecoveryBucket, cancellationToken).ConfigureAwait(false);
        }
        catch (NatsJSApiException ex) when (ex.Error.Code == 404)
        {
            return null; // "stream not found" — the only answer that means the bucket may be created
        }
    }

    /// <summary>
    /// Reports the differences between a live bucket and these options that change behaviour.
    /// Advisory: a bucket whose configuration cannot be read is used regardless.
    /// </summary>
    private async Task ReportDriftAsync(INatsKVStore store, CancellationToken cancellationToken)
    {
        if (_logger is null)
            return;

        StreamConfig config;
        try
        {
            config = (await store.GetStatusAsync(cancellationToken).ConfigureAwait(false)).Info.Config;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            _logger.LogDebug(ex, "Could not read the configuration of the NATS recovery bucket {Bucket}; skipping its drift check.", _options.RecoveryBucket);
            return;
        }

        // MaxAge is the bucket's garbage-collection ceiling. Below RecoveryStateExpiry it silently
        // shortens recovery: a registration is collected before its own expiry, and a response
        // arriving after that finds no callback to resume or fail the flow.
        if (config.MaxAge > TimeSpan.Zero && config.MaxAge < _options.RecoveryStateExpiry)
        {
            _logger.LogWarning(
                "The NATS recovery bucket {Bucket} already exists with max age {MaxAge}, shorter than RecoveryStateExpiry ({RecoveryStateExpiry}): registrations are collected before they expire, so a response arriving later than {MaxAge} finds no recovery callback. " +
                "An existing bucket is never modified by this library — raise the bucket's max age, or lower RecoveryStateExpiry.",
                _options.RecoveryBucket,
                config.MaxAge,
                _options.RecoveryStateExpiry,
                config.MaxAge);
        }

        if (config.NumReplicas != _options.RecoveryBucketReplicas)
        {
            _logger.LogWarning(
                "The NATS recovery bucket {Bucket} already exists with {Replicas} replica(s); RecoveryBucketReplicas is {DesiredReplicas}. " +
                "An existing bucket is never modified by this library — apply the change to the bucket yourself, or align the option with it.",
                _options.RecoveryBucket,
                config.NumReplicas,
                _options.RecoveryBucketReplicas);
        }
    }
}
