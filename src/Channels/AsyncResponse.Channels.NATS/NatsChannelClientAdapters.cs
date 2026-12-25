using Microsoft.Extensions.Logging;
using NATS.Client.Core;
using NATS.Client.JetStream;
using NATS.Client.JetStream.Models;
using NATS.Client.KeyValueStore;
using NATS.Net;
using System.Collections.Concurrent;
using System.Runtime.CompilerServices;
using System.Text;
using System.Text.Json;
using System.Threading.Channels;

namespace AsyncResponse.Channels.NATS;

/// <summary>Outcome of a response publish/probe over NATS request/reply.</summary>
internal enum NatsDeliveryOutcome
{
    /// <summary>A waiter acknowledged the message — confirmed delivery / confirmed live subscriber.</summary>
    Replied,

    /// <summary>
    /// No ack arrived within the timeout. A publish reports this only once the server is known to
    /// have processed the message and still to have a subscriber for it, one that only waiters can be,
    /// and treats it as delivered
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
    Unconfirmed,

    /// <summary>
    /// Somebody answered, but not a waiter: a JetStream stream that captures the subject
    /// acknowledges every message on it. Or nobody did, and that proves nothing, because NATS does not
    /// report "no responders" to this process even where nobody waits: a wildcard subscription hears the
    /// response subjects, or the server refuses this process its inbox. Whether a waiter is left cannot be
    /// told then, so this counts neither as delivered nor as "nobody is listening".
    /// </summary>
    AnsweredByOthers,

    /// <summary>
    /// Nobody acknowledged the message in time, but then a waiter said that it is there and has not read
    /// it. It may have subscribed after the message was sent (a wait that one host has handed over to
    /// another), so this is no delivery: the message has to be published once more. Never reported for a
    /// probe.
    /// </summary>
    Present
}

/// <summary>A JetStream stream that captures the channel's response subjects, and which of its subjects does.</summary>
internal readonly record struct NatsSubjectCapture(string Stream, string Subject);

/// <summary>A response message received by a waiter, decoupled from the NATS client types for testability.</summary>
/// <param name="Payload">The raw JSON body, or <c>null</c> for an empty (e.g. probe) message.</param>
/// <param name="IsProbe">Whether the message is a liveness probe rather than a real response.</param>
/// <param name="ReplyAsync">Acknowledges receipt to the publisher (a no-op when the message has no reply subject).</param>
internal readonly record struct NatsInboundResponse(string? Payload, bool IsProbe, Func<ValueTask> ReplyAsync)
{
    /// <summary>Why the client could not decode the message, in which case <see cref="Payload"/> says nothing; <c>null</c> otherwise.</summary>
    public Exception? Error { get; init; }
}

/// <summary>A live subscription to a correlation id's response subject.</summary>
internal interface INatsChannelSubscription : IAsyncDisposable
{
    /// <summary>
    /// Streams inbound response messages until the subscription is disposed or the token is cancelled. Throws
    /// when the server has refused the subscription, after the messages that arrived before that.
    /// </summary>
    IAsyncEnumerable<NatsInboundResponse> ReadAsync(CancellationToken cancellationToken);

    /// <summary>
    /// To be called when the wait is registered, before anything is triggered: throws when the server has refused
    /// the subscription by then. A server can also end it later. Then <paramref name="onEndedLater"/> is told, and must
    /// not block, and the reading goes on (the client subscribes again after its next reconnect); without it the
    /// reading ends with an error. Does nothing by default, so that out-of-package fakes keep compiling.
    /// </summary>
    void ConfirmRegistered(Action<NatsException>? onEndedLater)
    {
    }

    /// <summary>
    /// Ends the subscription like <see cref="IAsyncDisposable.DisposeAsync"/>, and before that waits up to
    /// <paramref name="limit"/> for the messages the server has already sent. Only disposes by default.
    /// </summary>
    ValueTask DrainAsync(TimeSpan limit) => DisposeAsync();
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

    /// <summary>
    /// A JetStream stream that captures every subject <paramref name="subject"/> stands for (its last
    /// token is a wildcard), or <c>null</c> when none does. Throws within seconds when the server cannot
    /// be asked. Carries a default (none) so out-of-package fakes keep compiling.
    /// </summary>
    Task<NatsSubjectCapture?> FindCapturingStreamAsync(string subject, CancellationToken cancellationToken)
        => Task.FromResult<NatsSubjectCapture?>(null);

    /// <summary>
    /// Whether "no responders" does not reach this process although nobody waits: asked beside
    /// <paramref name="subject"/>, a response subject, on one that no waiter uses. Throws within seconds when the
    /// server cannot be asked. Default: <c>false</c>, so that out-of-package fakes keep compiling.
    /// </summary>
    Task<bool> MissesNoRespondersAsync(string subject, CancellationToken cancellationToken) => Task.FromResult(false);

    /// <summary>
    /// Whether there is no connection at the moment. True as well for one that nobody has used yet: the client
    /// connects at the first call. Default: <c>false</c>, so that out-of-package fakes keep compiling.
    /// </summary>
    bool IsDisconnected => false;

    /// <summary>
    /// Whether the connection does not hear what it publishes itself (<c>NatsOpts.Echo = false</c>). Default:
    /// <c>false</c>, so that out-of-package fakes keep compiling.
    /// </summary>
    bool IsDeafToItself => false;

    /// <summary>What the subjects begin with on which the connection gets its answers. Default: <c>null</c>, not known.</summary>
    string? InboxPrefix => null;
}

/// <summary>The headers of the channel's messages. Hosts that do not know one of them ignore it.</summary>
internal static class NatsChannelHeaders
{
    /// <summary>Marks a request as a liveness probe rather than a response payload.</summary>
    public const string Probe = "AR-Probe";

    /// <summary>Names a response, and in a probe the response that it was sent behind.</summary>
    public const string MessageId = "AR-Message-Id";

    /// <summary>In the answer to such a probe: whether that response has been read there, <c>1</c> or <c>0</c>.</summary>
    public const string Read = "AR-Read";

    /// <summary>Longest <see cref="MessageId"/> a waiter remembers. What it reads is the sender's text.</summary>
    public const int MaxMessageIdLength = 64;

    public static NatsHeaders ForProbe() => new() { [Probe] = "1" };

    public static NatsHeaders ForMessage(string messageId) => new() { [MessageId] = messageId };

    public static NatsHeaders ForProbeBehind(string messageId) => new() { [Probe] = "1", [MessageId] = messageId };

    public static NatsHeaders ForAnswer(bool read) => new() { [Read] = read ? "1" : "0" };
}

/// <summary>
/// The text this package puts on the wire: plain UTF-8. Every call names the serializer, because the
/// client otherwise takes it from the registry of the connection, and the connection is the
/// application's: with a JSON registry a text travels as a quoted JSON string.
/// </summary>
internal static class NatsChannelText
{
    public static readonly NatsUtf8PrimitivesSerializer<string> Utf8 = NatsUtf8PrimitivesSerializer<string>.Default;

    /// <summary>
    /// The envelope inside <paramref name="text"/>. A host of an older version on a connection with a
    /// JSON registry sends it as one JSON string; an envelope itself never begins with a quote.
    /// </summary>
    public static string? Unquote(string? text)
    {
        if (text is not ['"', ..])
            return text;

        try
        {
            using var document = JsonDocument.Parse(text);
            return document.RootElement.GetString();
        }
        catch (Exception ex) when (ex is JsonException or InvalidOperationException) // the latter: half of a surrogate pair
        {
            return text; // malformed, and reported as such by whoever reads it
        }
    }
}

/// <summary>
/// The only answers to a request came from somebody who is not a waiter. A waiter's acknowledgement is
/// empty; a JetStream stream that captures the subject answers with a JSON object that names it.
/// </summary>
internal sealed class NatsForeignAnswerException(string? stream)
    : NatsException(stream is null ? "Something other than a waiter answered the request." : $"JetStream stream '{stream}' answered the request; no waiter did.")
{
    /// <summary>Whether <paramref name="answer"/> is not a waiter's, and then which stream it names, if any.</summary>
    public static bool Is(string? answer, out string? stream)
    {
        stream = null;
        // An older host's acknowledgement goes through the registry of its connection, and an empty
        // text becomes a pair of quotes in JSON: anything but an object may still be a waiter's.
        if (answer is not ['{', ..])
            return false;

        try
        {
            using var document = JsonDocument.Parse(answer);
            // Whoever sent this chose the text, and it goes into the log. A stream's name has 255 characters at most.
            if (document.RootElement.TryGetProperty("stream", out var name) && name.ValueKind == JsonValueKind.String)
                stream = DiagnosticText.EscapedExcerpt(name.GetString()!, 255);
        }
        catch (Exception ex) when (ex is JsonException or InvalidOperationException)
        {
            // Not a stream's either.
        }

        return true;
    }
}

/// <summary>
/// The minimal raw NATS operations the response channel cannot express through mockable interface
/// members: <c>RequestAsync</c> and <c>PingAsync</c> are NATS.Net extension methods, and a reply is a
/// Core publish. Isolating them here keeps <see cref="NatsResponseChannelClient"/> fully unit-testable;
/// only this tiny shim wraps the un-mockable network calls.
/// </summary>
internal interface INatsRawRequester
{
    /// <summary>
    /// Sends a request and awaits a waiter's reply, throwing <c>NatsNoRespondersException</c> /
    /// <c>NatsNoReplyException</c> / <see cref="NatsForeignAnswerException"/> on no responders / no
    /// timely reply / answers from others only, a <see cref="NatsPublishForbiddenException"/> when the server
    /// refuses it, and a <see cref="TimeoutException"/> when the connection was not there to send it.
    /// </summary>
    Task RequestAsync(string subject, string? payload, NatsHeaders? headers, TimeSpan timeout, CancellationToken cancellationToken);

    /// <summary>
    /// Asks the waiters on <paramref name="subject"/> whether one of them has read the message
    /// <paramref name="messageId"/>, and ends like <see cref="RequestAsync"/> when none answers. <c>false</c>: one is
    /// there and has not, or does not say, as a host of an older version, and that is the default.
    /// </summary>
    async Task<bool> AskWhetherReadAsync(string subject, string messageId, TimeSpan timeout, CancellationToken cancellationToken)
    {
        await RequestAsync(subject, payload: null, NatsChannelHeaders.ForProbeBehind(messageId), timeout, cancellationToken).ConfigureAwait(false);
        return false;
    }

    /// <summary>Establishes (and awaits registration of) a Core subscription to <paramref name="subject"/>.</summary>
    Task<INatsSub<string>> SubscribeAsync(string subject, CancellationToken cancellationToken);

    /// <summary>
    /// Routes the connection's MessageDropped events for <paramref name="subscription"/> to
    /// <paramref name="onDropped"/> (with the count already buffered) until the returned
    /// registration is disposed.
    /// </summary>
    IDisposable WatchDrops(INatsSub<string> subscription, Action<int> onDropped);

    /// <summary>
    /// Watches the subscription to <paramref name="subject"/> for a refusal by the server, see
    /// <see cref="NatsSubscriptionRefusals.Begin"/>. Default: <c>null</c>, none is ever reported.
    /// </summary>
    NatsSubscriptionRefusals.Watch? WatchRefusals(string subject, Action<NatsException> onRefused) => null;

    /// <summary>Publishes an empty acknowledgement to <paramref name="replyTo"/>, if that is an inbox.</summary>
    ValueTask PublishReplyAsync(string replyTo, CancellationToken cancellationToken);

    /// <summary>The same for a probe that names a message: the answer says whether that one has been read here. Default: without the word.</summary>
    ValueTask PublishAnswerAsync(string replyTo, bool read, CancellationToken cancellationToken) => PublishReplyAsync(replyTo, cancellationToken);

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

    /// <summary>See <see cref="INatsResponseChannelClient.FindCapturingStreamAsync"/>. Default: none.</summary>
    Task<NatsSubjectCapture?> FindCapturingStreamAsync(string subject, CancellationToken cancellationToken)
        => Task.FromResult<NatsSubjectCapture?>(null);

    /// <summary>See <see cref="INatsResponseChannelClient.MissesNoRespondersAsync"/>. Default: <c>false</c>.</summary>
    Task<bool> MissesNoRespondersAsync(string subject, CancellationToken cancellationToken) => Task.FromResult(false);

    /// <summary>See <see cref="INatsResponseChannelClient.IsDeafToItself"/>. Default: <c>false</c>.</summary>
    bool IsDeafToItself => false;

    /// <summary>See <see cref="INatsResponseChannelClient.InboxPrefix"/>. Default: <c>null</c>.</summary>
    string? InboxPrefix => null;

    /// <summary>
    /// Whether somebody who is not a waiter answers on the response subjects, so that a request takes its whole
    /// time to tell whether a waiter has answered as well. Default: <c>false</c>.
    /// </summary>
    bool OthersAnswer => false;

    /// <summary>Whether the connection is down, as far as the client knows. Default: <c>false</c>.</summary>
    bool IsDisconnected => false;
}

/// <summary>
/// Production <see cref="INatsRawRequester"/> over a NATS <see cref="INatsConnection"/>. Disposing
/// it unhooks its event handlers from the application-owned connection, which can outlive the
/// container (and be shared by several).
/// </summary>
internal sealed class NatsRawRequester : INatsRawRequester, IDisposable
{
    /// <summary>
    /// What the publish of a response gets on top of its own timeout, for the connection. NATS.Net starts
    /// the timeout once the request is sent, and before that waits for a lost connection to come back for
    /// as long as that takes. It looks for the server after about 0, 2, 6, 11, 16 and 21 seconds, so a
    /// restart is waited out. The job behind the response has finished: a publish that gives up makes its
    /// transport run it again.
    /// </summary>
    internal static readonly TimeSpan PublishConnectionWait = TimeSpan.FromSeconds(25);

    /// <summary>The same for a presence probe, whose answer may be "unknown".</summary>
    internal static readonly TimeSpan ProbeConnectionWait = TimeSpan.FromSeconds(5);

    /// <summary>
    /// How long NATS has to say which stream captures a subject. The host start is held for the answer. A
    /// cluster collects it from the streams' leaders for up to 4 seconds.
    /// </summary>
    internal static readonly TimeSpan StreamQuestionLimit = TimeSpan.FromSeconds(5);

    /// <summary>
    /// How long "no responders" may take. One round trip, and the same time as a PING gets
    /// (<see cref="NatsResponseChannelClient.ConnectionCheckTimeout"/>).
    /// </summary>
    internal static readonly TimeSpan NoRespondersTime = TimeSpan.FromSeconds(2);

    private readonly INatsConnection _connection;
    private readonly TimeProvider? _timeProvider;
    private readonly ILogger? _logger;
    private readonly NatsPublishPermissions _permissions;
    private readonly NatsSubscriptionRefusals _refusals;
    private readonly NatsGivenUpConnection _givenUp;
    private readonly NatsConnectionNews _news;
    private INatsJSContext? _jetStream;
    private int _limitReported;
    private int _inboxReported;
    private int _replySubjectReported;

    // 1 from the first answer that did not come from a waiter, for good: since then every answer to a
    // request is read, not only the first one.
    private int _othersAnswer;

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

    public NatsRawRequester(INatsConnection connection, TimeProvider? timeProvider = null, INatsJSContext? jetStream = null, ILogger? logger = null)
    {
        _connection = connection;
        _timeProvider = timeProvider;
        _jetStream = jetStream;
        _logger = logger;
        // Known already when the application has used its connection before: the next one is a
        // reconnect, also when that connection is down right now and its event is long past.
        _knownConnection = CurrentConnection;
        _connection.MessageDropped += OnMessageDroppedAsync;
        _connection.ConnectionDisconnected += OnConnectionDisconnectedAsync;
        _connection.ConnectionOpened += OnConnectionOpenedAsync;
        _permissions = new NatsPublishPermissions(connection);
        _refusals = new NatsSubscriptionRefusals(connection, ReportUnclaimedLimit, ReportRefusedInbox);
        _givenUp = new NatsGivenUpConnection(connection, logger);
        _news = new NatsConnectionNews(connection, logger, timeProvider);
    }

    /// <inheritdoc />
    public bool IsDeafToItself => _connection.Opts is { Echo: false };

    /// <inheritdoc />
    public string? InboxPrefix => _connection.Opts?.InboxPrefix;

    /// <inheritdoc />
    public bool OthersAnswer => Volatile.Read(ref _othersAnswer) != 0;

    /// <inheritdoc />
    public bool IsDisconnected => _connection.ConnectionState != NatsConnectionState.Open;

    /// <summary>Runs the RequestAsync operation.</summary>
    public async Task RequestAsync(string subject, string? payload, NatsHeaders? headers, TimeSpan timeout, CancellationToken cancellationToken)
        => await SendAsync(subject, payload, headers, timeout, cancellationToken).ConfigureAwait(false);

    /// <inheritdoc />
    public async Task<bool> AskWhetherReadAsync(string subject, string messageId, TimeSpan timeout, CancellationToken cancellationToken)
    {
        var answer = await SendAsync(subject, payload: null, NatsChannelHeaders.ForProbeBehind(messageId), timeout, cancellationToken).ConfigureAwait(false);
        return answer is not null && answer.TryGetValue(NatsChannelHeaders.Read, out var read) && read == "1";
    }

    /// <summary>Sends one request within its limits, and returns the headers of the waiter's answer.</summary>
    private async Task<NatsHeaders?> SendAsync(string subject, string? payload, NatsHeaders? headers, TimeSpan timeout, CancellationToken cancellationToken)
    {
        // A probe has no payload.
        var connectionWait = payload is null ? ProbeConnectionWait : PublishConnectionWait;
        var limit = timeout < AsyncResponseChannelOptions.MaxTimerBackedTimeout - connectionWait
            ? timeout + connectionWait
            : AsyncResponseChannelOptions.MaxTimerBackedTimeout;
        NatsHeaders? answer;
        try
        {
            answer = await _permissions.CallAsync(
                subject,
                permitted => BoundedCall.RunAsync(
                    token => UntilTheLimitAsync(attempt => AskWaitersAsync(subject, payload, headers, timeout, attempt), token),
                    limit,
                    "A request over the NATS connection",
                    permitted,
                    _timeProvider),
                cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is NatsNoRespondersException or NatsForeignAnswerException)
        {
            // Before the caller judges the answer: on a connection that only just replaced another
            // one it is no proof that nobody is left.
            NoteConnection(reopened: false);
            throw;
        }
        catch (Exception) when (_givenUp.ReportAndPass())
        {
            throw; // never reached: the filter reports and passes
        }

        NoteConnection(reopened: false);
        return answer;
    }

    /// <summary>
    /// How long a request waits for the connection is for this class to say. The client may give up sooner
    /// (see <see cref="NatsOwnCancellation"/>), and has sent nothing then: the request is made again, until
    /// <paramref name="limit"/> trips.
    /// </summary>
    private async Task<T> UntilTheLimitAsync<T>(Func<CancellationToken, Task<T>> request, CancellationToken limit)
    {
        while (true)
        {
            try
            {
                return await request(limit).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (!limit.IsCancellationRequested)
            {
                await Task.Delay(TimeSpan.FromMilliseconds(50), _timeProvider ?? TimeProvider.System, limit).ConfigureAwait(false);
            }
        }
    }

    /// <summary>
    /// Sends one request and returns once a waiter has answered it. Normally only waiters listen, and
    /// the first answer is theirs. When it is not, theirs may have come second and gone unread, so the
    /// request is sent once more, and from then on all answers to every request are read. (The same request, not
    /// a probe: a waiter that answers a probe need not have received the message before it.)
    /// </summary>
    private async Task<NatsHeaders?> AskWaitersAsync(string subject, string? payload, NatsHeaders? headers, TimeSpan timeout, CancellationToken cancellationToken)
    {
        // Pinned per call: the channel's lost-subscriber routing and liveness probe both rest on
        // a no-responders 503 THROWING. Left unset, that follows the app-supplied connection's
        // RequestReplyMode, and once the application sets Direct explicitly the sentinel arrives
        // as an ordinary (discarded) reply — a dead subject then looks answered and the response
        // is dropped.
        var replyOpts = new NatsSubOpts { Timeout = timeout, ThrowIfNoResponders = true };
        if (Volatile.Read(ref _othersAnswer) == 0)
        {
            var first = await _connection.RequestAsync<string, string>(
                subject,
                payload,
                headers: headers,
                requestSerializer: NatsChannelText.Utf8,
                replySerializer: NatsChannelText.Utf8,
                replyOpts: replyOpts,
                cancellationToken: cancellationToken).ConfigureAwait(false);
            if (!NatsForeignAnswerException.Is(first.Data, out var other))
                return first.Headers;

            ReportForeignAnswer(subject, other);
        }

        NatsForeignAnswerException? foreign = null;
        await foreach (var answer in _connection.RequestManyAsync<string, string>(
            subject,
            payload,
            headers: headers,
            requestSerializer: NatsChannelText.Utf8,
            replySerializer: NatsChannelText.Utf8,
            // A waiter's answer is the empty one, which by default would end the reading unseen.
            replyOpts: replyOpts with { StopOnEmptyMsg = false },
            cancellationToken: cancellationToken).ConfigureAwait(false))
        {
            if (!NatsForeignAnswerException.Is(answer.Data, out var other))
                return answer.Headers;

            foreign ??= new NatsForeignAnswerException(other);
        }

        throw foreign ?? (Exception)new NatsNoReplyException();
    }

    private void ReportForeignAnswer(string subject, string? stream)
    {
        if (Interlocked.Exchange(ref _othersAnswer, 1) != 0)
            return;

        SafeLog.Try((Logger: _logger, Subject: subject, Who: stream is null ? "Something other than a waiter" : $"JetStream stream '{stream}'"), static state => state.Logger?.LogError(
            "{Who} answers messages on the NATS channel's response subjects (here {Subject}). NATS can then no longer tell whether a waiter is left, so a response whose waiter is gone is not recovered but handed back for redelivery. " +
            "Nothing but the channel's waiters may listen there: take the subjects out of the stream or the service, or give the channel a SubjectPrefix of its own. Reported once.",
            state.Who,
            state.Subject));
    }

    /// <inheritdoc />
    public Task<NatsSubjectCapture?> FindCapturingStreamAsync(string subject, CancellationToken cancellationToken)
        => BoundedCall.RunAsync(
            token => FindCapturingStreamCoreAsync(subject, token),
            StreamQuestionLimit,
            "Asking JetStream which streams capture the response subjects",
            cancellationToken,
            _timeProvider);

    private async Task<NatsSubjectCapture?> FindCapturingStreamCoreAsync(string subject, CancellationToken cancellationToken)
    {
        var jetStream = _jetStream ??= new NatsJSContext(_connection, new NatsJSOpts(_connection.Opts));
        await foreach (var stream in jetStream.ListStreamsAsync(subject, cancellationToken).ConfigureAwait(false))
        {
            // Listed is every stream that shares a subject with the pattern. One that captures a single
            // literal subject below the prefix (the transport's own response subject may be there) takes
            // nothing away from the waiters.
            var config = stream.Info.Config;
            if (config.Subjects?.FirstOrDefault(captured => NatsSubjectSchema.Captures(captured, subject)) is { } captured
                && await SomebodyListensAsync(subject, cancellationToken).ConfigureAwait(false))
            {
                return new NatsSubjectCapture(config.Name ?? "?", captured);
            }
        }

        // The client ends a listing quietly when its token trips, which is not the answer "none".
        cancellationToken.ThrowIfCancellationRequested();
        return null;
    }

    /// <inheritdoc />
    public Task<bool> MissesNoRespondersAsync(string subject, CancellationToken cancellationToken)
        => BoundedCall.RunAsync(
            token => UntilTheLimitAsync(attempt => SomebodyListensAsync(subject, attempt), token),
            NoRespondersTime + ProbeConnectionWait,
            "Asking NATS whether anybody listens on a subject that no waiter uses",
            cancellationToken,
            _timeProvider);

    /// <summary>
    /// Whether anybody listens beside <paramref name="subject"/> on a subject that no waiter uses, as far as this
    /// process can tell: it looks the same when the server refuses it the inbox that the answer goes to. At the start
    /// a stream's listing alone does not prove a capture: an account may import the JetStream API of another one, and is
    /// then told about that account's streams, which do not hear this account's messages.
    /// </summary>
    private async Task<bool> SomebodyListensAsync(string subject, CancellationToken cancellationToken)
    {
        try
        {
            await _connection.RequestAsync<string, string>(
                NatsSubjectSchema.UnusedBeside(subject),
                data: null,
                headers: NatsChannelHeaders.ForProbe(),
                requestSerializer: NatsChannelText.Utf8,
                replySerializer: NatsChannelText.Utf8,
                replyOpts: new NatsSubOpts { Timeout = NoRespondersTime, ThrowIfNoResponders = true },
                cancellationToken: cancellationToken).ConfigureAwait(false);
            return true;
        }
        catch (NatsNoRespondersException)
        {
            return false;
        }
        catch (NatsNoReplyException)
        {
            return true; // a subscriber that answers nothing, or a stream that acknowledges nothing
        }
    }

    /// <summary>Runs the SubscribeAsync operation.</summary>
    public async Task<INatsSub<string>> SubscribeAsync(string subject, CancellationToken cancellationToken)
    {
        try
        {
            return await _connection.SubscribeCoreAsync<string>(subject, serializer: NatsChannelText.Utf8, cancellationToken: cancellationToken).ConfigureAwait(false);
        }
        catch (Exception) when (_givenUp.ReportAndPass())
        {
            throw; // never reached: the filter reports and passes
        }
    }

    /// <inheritdoc />
    public NatsSubscriptionRefusals.Watch? WatchRefusals(string subject, Action<NatsException> onRefused) => _refusals.Begin(subject, onRefused);

    private void ReportUnclaimedLimit(string error)
    {
        if (Interlocked.Exchange(ref _limitReported, 1) != 0)
            return;

        SafeLog.Try((Logger: _logger, Error: error), static state => state.Logger?.LogError(
            "The NATS server refused a subscription of this process ({Error}): the connection has as many as its max_subscriptions allows. If the client had renewed it after a reconnect, a wait in this process no longer hears its response. " +
            "If it was for a fetch, the worker or response subscriber of the NATS transport takes nothing until a wait ends. Each wait needs a subscription, and a flow that waits in this process has one: " +
            "raise the limit above WorkerSubscriber.MaxWaitingJobs and all other waits together, or spread them over more hosts. Reported once.",
            DiagnosticText.EscapedExcerpt(state.Error, 255)));
    }

    /// <summary>
    /// The answers to all requests of the connection go to its inbox. A server that refuses it says so only here; each
    /// request looks like one that nobody has answered.
    /// </summary>
    private void ReportRefusedInbox(string subject)
    {
        if (_connection.Opts?.InboxPrefix is not { Length: > 0 } inbox
            || !subject.StartsWith(inbox + ".", StringComparison.Ordinal)
            || Interlocked.Exchange(ref _inboxReported, 1) != 0)
        {
            return;
        }

        SafeLog.Try((Logger: _logger, Subject: subject), static state => state.Logger?.LogError(
            "The NATS user may not subscribe to '{Subject}', the inbox of this process's connection, so no request of the process is ever answered: it can create no wait, and what it publishes is delivered but never confirmed. " +
            "Grant the user that permission, or set NatsOpts.InboxPrefix to the inbox that it may use. Reported once.",
            DiagnosticText.EscapedExcerpt(state.Subject, 255)));
    }

    /// <inheritdoc cref="PublishAsync" />
    public ValueTask PublishReplyAsync(string replyTo, CancellationToken cancellationToken)
        => PublishAsync(replyTo, headers: null, cancellationToken);

    /// <inheritdoc cref="PublishAsync" />
    public ValueTask PublishAnswerAsync(string replyTo, bool read, CancellationToken cancellationToken)
        => PublishAsync(replyTo, NatsChannelHeaders.ForAnswer(read), cancellationToken);

    /// <summary>
    /// Publishes an acknowledgement. The sender of a message names the subject for it, and this process publishes
    /// there with the application's own rights, so only to an inbox: anything else would lend those rights to the
    /// sender, and an empty message is a complete request to JetStream (purge this stream, delete that one).
    /// </summary>
    private ValueTask PublishAsync(string replyTo, NatsHeaders? headers, CancellationToken cancellationToken)
    {
        if (IsInbox(replyTo))
            return _connection.PublishAsync(replyTo, string.Empty, headers, serializer: NatsChannelText.Utf8, cancellationToken: cancellationToken);

        if (Interlocked.Exchange(ref _replySubjectReported, 1) == 0)
        {
            SafeLog.Try((Logger: _logger, ReplyTo: replyTo), static state => state.Logger?.LogWarning(
                "A message on a response subject asks for its acknowledgement on {ReplyTo}, which is no inbox, so it gets none, and its publisher waits out its whole confirmation time. " +
                "If the publisher is a host of this application with a NatsOpts.InboxPrefix of its own, let that prefix begin with _INBOX_. Reported once per process.",
                DiagnosticText.EscapedExcerpt(state.ReplyTo, 255)));
        }

        return ValueTask.CompletedTask;
    }

    /// <summary>
    /// Whether a client waits for answers on <paramref name="subject"/>: one below <c>_INBOX</c>, or below a private
    /// inbox named <c>_INBOX_something</c>, as NATS suggests, or below this connection's own prefix. <c>_R_</c> is what
    /// the server puts there when the publisher is in another account; no client can send that itself.
    /// </summary>
    private bool IsInbox(string subject)
    {
        if (_connection.Opts?.InboxPrefix is { Length: > 0 } own
            && subject.Length > own.Length + 1
            && subject[own.Length] == '.'
            && subject.StartsWith(own, StringComparison.Ordinal))
        {
            return true;
        }

        return (subject.StartsWith("_INBOX", StringComparison.Ordinal) && subject.Contains('.', StringComparison.Ordinal))
            || subject.StartsWith("_R_.", StringComparison.Ordinal);
    }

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
        catch (Exception) when (_givenUp.ReportAndPass())
        {
            throw; // never reached: the filter reports and passes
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
        _permissions.Dispose();
        _refusals.Dispose();
        _news.Dispose();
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
internal sealed class NatsResponseChannelClient(INatsRawRequester _raw, TimeProvider? timeProvider = null) : INatsResponseChannelClient, IDisposable
{
    private readonly TimeProvider _clock = timeProvider ?? TimeProvider.System;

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

    /// <summary>
    /// How long a waiter that has left the last message unacknowledged is waited for, on top of one round trip.
    /// The last part of it is for the presence question. A "no responders" for the message itself, which came
    /// together with the PONG, is read in that time as well.
    /// </summary>
    private static readonly TimeSpan SilentWaiterTime = TimeSpan.FromMilliseconds(500);
    private static readonly TimeSpan ReadingTime = TimeSpan.FromMilliseconds(100);

    // Subjects whose last message nobody has acknowledged, though somebody listens. Forgotten all at once when
    // there are many: the next message for one of them then waits its whole time, as if it were the first.
    private const int MaxSilentSubjects = 1_000;
    private readonly ConcurrentDictionary<string, bool> _silent = new(StringComparer.Ordinal);

    // What the waits of this process have read lately, by subject. Forgotten all at once like the silent ones; a wait
    // keeps its own.
    private const int MaxReadSubjects = 1_000;
    private readonly ConcurrentDictionary<string, ReadMessages> _read = new(StringComparer.Ordinal);
    private int _readSubjects;

    /// <summary>
    /// The messages that were read on <paramref name="subject"/>, shared by all waits of this process on it. The question
    /// whether a message was read can reach the next wait on an id instead of the one that has read it and is over by
    /// then. "Not read" would send the message to the next wait, whose response it is not.
    /// </summary>
    private ReadMessages ReadOn(string subject)
    {
        if (_read.TryGetValue(subject, out var read))
            return read;

        if (Interlocked.Increment(ref _readSubjects) > MaxReadSubjects)
        {
            Volatile.Write(ref _readSubjects, 1);
            _read.Clear();
        }

        return _read.GetOrAdd(subject, static _ => new ReadMessages());
    }

    /// <summary>The ids of the last messages that were read on a subject.</summary>
    private sealed class ReadMessages
    {
        // More messages than this between a message and the question behind it are a flood; the message is then sent
        // once more, which at-least-once delivery allows.
        private const int Most = 100;
        private readonly Queue<string> _ids = new();

        public void Add(string id)
        {
            lock (_ids)
            {
                if (_ids.Count == Most)
                    _ids.Dequeue();
                _ids.Enqueue(id);
            }
        }

        public bool Contains(string id)
        {
            lock (_ids)
                return _ids.Contains(id);
        }
    }

    /// <summary>Runs the RequestAsync operation.</summary>
    public async Task<NatsDeliveryOutcome> RequestAsync(string subject, string? payload, bool probe, TimeSpan timeout, CancellationToken cancellationToken)
    {
        if (probe)
            return await AskAsync(subject, payload, messageId: null, timeout, cancellationToken).ConfigureAwait(false);

        var messageId = Nuid.NewNuid();

        // Not where others answer as well: the request then needs its whole time to tell who has. Nor while the
        // connection is down: the request waits for it to come back.
        var brief = _silent.ContainsKey(subject) && timeout > SilentWaiterTime && !_raw.OthersAnswer && !_raw.IsDisconnected;
        var outcome = brief
            ? await AskSilentWaiterAsync(subject, payload, messageId, timeout, cancellationToken).ConfigureAwait(false)
            : await AskAsync(subject, payload, messageId, timeout, cancellationToken).ConfigureAwait(false);

        if (outcome is NatsDeliveryOutcome.NoReply)
        {
            if (_silent.Count >= MaxSilentSubjects)
                _silent.Clear();
            _silent[subject] = true;
        }
        else if (outcome is not NatsDeliveryOutcome.Unconfirmed)
        {
            _silent.TryRemove(subject, out _);
        }

        return outcome;
    }

    /// <summary>
    /// Publishes a message for a waiter that has not acknowledged the one before. It is probably still busy, and to
    /// wait out the whole time for each further message would hold up the responses behind it for the same
    /// outcome: it counts as delivered. All that has to be known for that is known once a PING sent after the
    /// message is answered. The server handles both in order, so the message has arrived then, and if nobody listened
    /// for it, the server has said so before the PONG.
    /// </summary>
    private async Task<NatsDeliveryOutcome> AskSilentWaiterAsync(string subject, string? payload, string messageId, TimeSpan timeout, CancellationToken cancellationToken)
    {
        var sentOn = new SentOn(_raw.CurrentConnection, _raw.Reconnects);
        using var over = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        var request = AskAsync(subject, payload, messageId, timeout, over.Token);
        var silence = JudgeSilenceAsync(subject, messageId, sentOn, over.Token);
        try
        {
            await Task.WhenAny(request, silence).ConfigureAwait(false);

            // The waiter that has read the message has acknowledged it before it comes to the question. But another wait
            // on the id may have answered first, or it is a host of an older version, which does not say what it has read.
            if (silence is { IsCompletedSuccessfully: true, Result: NatsDeliveryOutcome.Present })
                await Task.WhenAny(request, Task.Delay(ReadingTime, _clock, over.Token)).ConfigureAwait(false);
            return await (request.IsCompleted ? request : silence).ConfigureAwait(false);
        }
        finally
        {
            // The other one is not needed any more.
            await over.CancelAsync().ConfigureAwait(false);
            _ = ObserveAsync(Task.WhenAll(request, silence));
        }

        static async Task ObserveAsync(Task ended) => await ended.ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
    }

    private async Task<NatsDeliveryOutcome> JudgeSilenceAsync(string subject, string messageId, SentOn sentOn, CancellationToken cancellationToken)
    {
        // Not at once: the message may still be waiting its turn to be written, and the PING has to come after it.
        await Task.Delay(SilentWaiterTime - ReadingTime, _clock, cancellationToken).ConfigureAwait(false);
        return await JudgeUnacknowledgedAsync(subject, messageId, sentOn, ReadingTime, cancellationToken).ConfigureAwait(false);
    }

    /// <param name="subject">The response subject.</param>
    /// <param name="payload">The response, or <c>null</c> for a presence probe.</param>
    /// <param name="messageId">What the response is called in the question behind it; <c>null</c> for a presence probe.</param>
    /// <param name="timeout">How long to wait for an answer.</param>
    /// <param name="cancellationToken">The caller's token.</param>
    private async Task<NatsDeliveryOutcome> AskAsync(string subject, string? payload, string? messageId, TimeSpan timeout, CancellationToken cancellationToken)
    {
        var sentOn = new SentOn(_raw.CurrentConnection, _raw.Reconnects);

        try
        {
            var headers = messageId is null ? NatsChannelHeaders.ForProbe() : NatsChannelHeaders.ForMessage(messageId);
            await _raw.RequestAsync(subject, payload, headers, timeout, cancellationToken).ConfigureAwait(false);
            return NatsDeliveryOutcome.Replied;
        }
        catch (NatsForeignAnswerException)
        {
            return NatsDeliveryOutcome.AnsweredByOthers;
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
            return messageId is null
                ? NatsDeliveryOutcome.NoReply
                : await JudgeUnacknowledgedAsync(subject, messageId, sentOn, ConnectionCheckTimeout, cancellationToken).ConfigureAwait(false);
        }
        catch (NatsPayloadTooLargeException ex)
        {
            // The client refuses a message above the server's max_payload (1 MiB by default) before
            // sending it — deterministically, on every attempt. As a NatsException it would look like a
            // transient connection error, and the ingress would run its whole retry ladder for a
            // response that can never be delivered on this channel before escalating it.
            // InvalidDataException is the ingress's "unprocessable, escalate now" signal. The message
            // carries sizes only.
            throw new InvalidDataException(
                $"The response for subject '{subject}' exceeds the NATS server's max_payload and cannot be delivered over the NATS channel: {ex.Message}",
                ex);
        }
    }

    /// <summary>
    /// What became of a publish that nobody acknowledged in time. The silence itself says little: the
    /// client neither resends what a lost connection took with it nor fails the request waiting for
    /// it, a connection that died without a word looks open until the client's own keep-alive
    /// notices, minutes later, and a "no responders" that arrives after the timeout is not heard. So
    /// up to three questions, the first two within <see cref="ConnectionCheckTimeout"/> together:
    /// <list type="number">
    /// <item><description>Did the server get the message? The connection it went out on must still be
    /// the current one, and must answer a PING: the server handles what one connection sends in
    /// order, so its PONG comes after it processed the message.</description></item>
    /// <item><description>Did the message have a subscriber, and has that read it? A probe behind it asks for the "no
    /// responders" that may have gone unheard, and names the message. A waiter that has read it was only slow to
    /// acknowledge it. One that has not, or does not say, proves only that it is there now: it may have subscribed
    /// after the message went to one that is gone (<see cref="NatsDeliveryOutcome.Present"/>). It has
    /// <paramref name="answerTime"/> for that.</description></item>
    /// <item><description>Silence again is a subscriber too busy to answer, or one whose host died without closing its
    /// connection, whose subscription the server keeps until its ping timeout; both count as delivered. But only if
    /// "no responders" would have been heard. So it is asked for on a subject that no waiter uses: it does not come
    /// while a wildcard subscription hears the response subjects, or while the server refuses this process its inbox,
    /// and then the silence proves nothing (<see cref="NatsDeliveryOutcome.AnsweredByOthers"/>).</description></item>
    /// </list>
    /// </summary>
    private async Task<NatsDeliveryOutcome> JudgeUnacknowledgedAsync(string subject, string messageId, SentOn sentOn, TimeSpan answerTime, CancellationToken cancellationToken)
    {
        // No connection is known for the publish that opened the client's first one, and never when
        // the server names none. The connection that is up now must then be the one to answer, and no
        // reconnect may have been noticed since the publish; a replacement that nobody noticed, of a
        // first connection that nothing was answered on, goes undetected.
        var connection = sentOn.Connection ?? _raw.CurrentConnection;
        if (WasReplaced())
            return NatsDeliveryOutcome.Unconfirmed;

        using (var limit = new CancellationTokenSource(ConnectionCheckTimeout, _clock))
        using (var bound = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, limit.Token))
        {
            try
            {
                await _raw.FlushAsync(bound.Token).ConfigureAwait(false);
            }
            catch (Exception) when (!cancellationToken.IsCancellationRequested)
            {
                return NatsDeliveryOutcome.Unconfirmed;
            }

            if (WasReplaced())
                return NatsDeliveryOutcome.Unconfirmed; // the PONG may be a replacement connection's

            try
            {
                return await _raw.AskWhetherReadAsync(subject, messageId, answerTime, bound.Token).ConfigureAwait(false)
                    ? NatsDeliveryOutcome.Replied
                    : NatsDeliveryOutcome.Present;
            }
            catch (NatsForeignAnswerException)
            {
                return NatsDeliveryOutcome.AnsweredByOthers;
            }
            catch (NatsNoRespondersException)
            {
                return NatsDeliveryOutcome.NoResponders;
            }
            catch (NatsNoReplyException)
            {
                // Silence.
            }
            catch (Exception) when (!cancellationToken.IsCancellationRequested)
            {
                // The bound lapsed in silence, or the connection failed after all and leaves the question open.
                if (!bound.IsCancellationRequested)
                    return NatsDeliveryOutcome.Unconfirmed;
            }
        }

        // The client tells no waiting request that its connection is gone: that is silence as well.
        if (_raw.IsDisconnected || WasReplaced())
            return NatsDeliveryOutcome.Unconfirmed;

        bool silenceIsWorthless;
        try
        {
            silenceIsWorthless = await _raw.MissesNoRespondersAsync(subject, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception) when (!cancellationToken.IsCancellationRequested)
        {
            return NatsDeliveryOutcome.Unconfirmed;
        }

        if (_raw.IsDisconnected || WasReplaced())
            return NatsDeliveryOutcome.Unconfirmed;
        return silenceIsWorthless ? NatsDeliveryOutcome.AnsweredByOthers : NatsDeliveryOutcome.NoReply;

        bool WasReplaced()
            => (sentOn.Connection is null && _raw.Reconnects != sentOn.Reconnects)
                || (connection is not null && !NatsRawRequester.IsSameConnection(connection, _raw.CurrentConnection));
    }

    /// <summary>What was known of the connection when a message was sent.</summary>
    private readonly record struct SentOn(INatsServerInfo? Connection, int Reconnects);

    /// <summary>Runs the SubscribeAsync operation.</summary>
    public async Task<INatsChannelSubscription> SubscribeAsync(string subject, Action<int> onMessagesDropped, CancellationToken cancellationToken)
    {
        var channelSubscription = new NatsChannelSubscription(_raw, _clock, this, subject);

        // Before the server is asked: its refusal can be here before the client has returned.
        var refusals = _raw.WatchRefusals(subject, channelSubscription.Refuse);
        try
        {
            var subscription = await _raw.SubscribeAsync(subject, cancellationToken).ConfigureAwait(false);
            channelSubscription.Begin(subscription, _raw.WatchDrops(subscription, onMessagesDropped), refusals);
            return channelSubscription;
        }
        catch
        {
            refusals?.Dispose();
            throw;
        }
    }

    /// <summary>Runs the FlushAsync operation.</summary>
    public Task FlushAsync(CancellationToken cancellationToken) => _raw.FlushAsync(cancellationToken);

    /// <inheritdoc />
    public IDisposable? WatchReconnects(Action onReconnected) => _raw.WatchReconnects(onReconnected);

    /// <inheritdoc />
    public Task<NatsSubjectCapture?> FindCapturingStreamAsync(string subject, CancellationToken cancellationToken)
        => _raw.FindCapturingStreamAsync(subject, cancellationToken);

    /// <inheritdoc />
    public Task<bool> MissesNoRespondersAsync(string subject, CancellationToken cancellationToken)
        => _raw.MissesNoRespondersAsync(subject, cancellationToken);

    /// <inheritdoc />
    public bool IsDisconnected => _raw.IsDisconnected;

    /// <inheritdoc />
    public bool IsDeafToItself => _raw.IsDeafToItself;

    /// <inheritdoc />
    public string? InboxPrefix => _raw.InboxPrefix;

    private sealed class NatsChannelSubscription(INatsRawRequester _raw, TimeProvider _clock, NatsResponseChannelClient _client, string _subject) : INatsChannelSubscription
    {
        private readonly object _gate = new();
        private ReadMessages? _readHere;
        private INatsSub<string>? _subscription;
        private IDisposable? _dropWatch;
        private NatsSubscriptionRefusals.Watch? _refusals;
        private NatsException? _refusal;
        private Action<NatsException>? _onEndedLater;

        /// <summary>The client has subscribed.</summary>
        public void Begin(INatsSub<string> subscription, IDisposable? dropWatch, NatsSubscriptionRefusals.Watch? refusals)
        {
            bool refused;
            lock (_gate)
            {
                (_subscription, _dropWatch, _refusals) = (subscription, dropWatch, refusals);
                refused = _refusal is not null;
            }

            if (refused)
                _ = EndAsync(subscription);
        }

        /// <summary>The server has refused the subscription, or has ended it. Runs on the client's event loop.</summary>
        public void Refuse(NatsException refusal)
        {
            INatsSub<string>? subscription = null;
            Action<NatsException>? tell;
            lock (_gate)
            {
                if (_refusal is not null)
                    return;

                tell = _onEndedLater;
                if (tell is null)
                {
                    _refusal = refusal;
                    subscription = _subscription;
                }
            }

            tell?.Invoke(refusal);
            if (subscription is not null)
                _ = EndAsync(subscription);
        }

        /// <summary>Ends the client's half, and with it the reading, once it has read what arrived before.</summary>
        private static async Task EndAsync(INatsSub<string> subscription)
        {
            try
            {
                await subscription.DisposeAsync().ConfigureAwait(false);
            }
            catch
            {
                // The reading ends all the same.
            }
        }

        private void ThrowIfRefused()
        {
            NatsException? refusal;
            lock (_gate)
                refusal = _refusal;
            if (refusal is not null)
                throw refusal;
        }

        /// <inheritdoc />
        public void ConfirmRegistered(Action<NatsException>? onEndedLater)
        {
            _refusals?.Registered();
            lock (_gate)
                _onEndedLater = onEndedLater;
            ThrowIfRefused();
        }

        /// <summary>Runs the ReadAsync operation.</summary>
        public async IAsyncEnumerable<NatsInboundResponse> ReadAsync([EnumeratorCancellation] CancellationToken cancellationToken)
        {
            try
            {
                await foreach (var message in _subscription!.Msgs.ReadAllAsync(cancellationToken).ConfigureAwait(false))
                {
                    var headers = message.Headers;
                    var isProbe = headers is not null
                        && headers.TryGetValue(NatsChannelHeaders.Probe, out var marker)
                        && marker == "1";

                    // Read means what an acknowledgement means: the server hands messages over in the order in which
                    // their sender published them, so a waiter that was there has read the message by the time it
                    // comes to the question behind it.
                    bool? hasRead = null;
                    if (headers is not null
                        && headers.TryGetValue(NatsChannelHeaders.MessageId, out var named)
                        && named.ToString() is { Length: > 0 and <= NatsChannelHeaders.MaxMessageIdLength } messageId)
                    {
                        _readHere ??= _client.ReadOn(_subject);
                        if (isProbe)
                            hasRead = _readHere.Contains(messageId);
                        else
                            _readHere.Add(messageId);
                    }

                    var replyTo = message.ReplyTo;
                    ValueTask Reply()
                        => string.IsNullOrEmpty(replyTo) ? ValueTask.CompletedTask
                            : hasRead is { } read ? _raw.PublishAnswerAsync(replyTo, read, CancellationToken.None)
                            : _raw.PublishReplyAsync(replyTo, CancellationToken.None);

                    yield return new NatsInboundResponse(NatsChannelText.Unquote(message.Data), isProbe, Reply)
                    {
                        // Not the client's own error: it quotes the header line it could not parse.
                        Error = message.Error is { } error
                            ? new InvalidDataException($"The NATS client could not decode a message on this wait's response subject ({error.GetType().Name}), so its content is lost.")
                            : null
                    };
                }

                ThrowIfRefused();
            }
            finally
            {
                // The stream ended (disposed, or ended by its lifetime token when teardown did not
                // complete): nothing is left to report a drop or a refusal to.
                _dropWatch?.Dispose();
                _refusals?.Dispose();
            }
        }

        /// <inheritdoc />
        public async ValueTask DrainAsync(TimeSpan limit)
        {
            // On a connection that is down nothing is on its way: the server has dropped the subscription with it.
            if (!_raw.IsDisconnected)
            {
                // The client ends the subscription, waits for the answer to a PING behind that, and still delivers
                // what arrives before it.
                using var lapsed = new CancellationTokenSource(limit, _clock);
                await _subscription!.DrainAsync(lapsed.Token).ConfigureAwait(false);
            }

            await DisposeAsync().ConfigureAwait(false);
        }

        /// <summary>Releases resources held by this instance.</summary>
        public ValueTask DisposeAsync()
        {
            _dropWatch?.Dispose();
            _refusals?.Dispose();
            return _subscription!.DisposeAsync();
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

    /// <summary>
    /// Whether the leader that answers the reads still leads (see <see cref="NatsBucketLeader"/>).
    /// Carries a default so out-of-package fakes keep compiling.
    /// </summary>
    Task<NatsBucketLeader> CheckLeaderAsync(CancellationToken cancellationToken) => Task.FromResult(NatsBucketLeader.Unreplicated);
}

/// <summary>What the leader of the recovery bucket's stream knows about its own standing.</summary>
internal enum NatsBucketLeader
{
    /// <summary>The stream has no replicas, so nobody else can have become its leader.</summary>
    Unreplicated,

    /// <summary>A majority of the stream's servers, the leader included, heard from each other a moment ago.</summary>
    Confirmed,

    /// <summary>The leader has not heard from a majority for so long that the others may have elected another one.</summary>
    Unconfirmed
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

    // JetStream ApiError.ErrCode for "stream not found".
    private const int StreamNotFoundErrCode = 10059;

    /// <summary>
    /// How recently a replica must have been heard from to count as following this leader. Below the
    /// shortest silence after which JetStream's servers elect another leader (4 seconds); a healthy
    /// replica answers a heartbeat every second.
    /// </summary>
    private static readonly TimeSpan ReplicaSilenceLimit = TimeSpan.FromSeconds(3);

    private readonly FirstUseGate _openGate = new();
    private INatsKVStore? _store;
    private INatsJSStream? _stream;
    private bool _openedBefore; // under the gate

    private string StreamName => "KV_" + _options.RecoveryBucket;

    /// <summary>
    /// Runs <paramref name="operation"/> on the bucket. When the bucket turns out to be gone (deleted
    /// so that it is created with other settings, or lost with a server's storage) it is opened again,
    /// created if need be, and the operation is run once more. The opened handles hold nothing but
    /// names: without this every wait of the process would go on failing until some process restarts
    /// and creates the bucket.
    /// </summary>
    private Task<T> OnBucketAsync<T>(Func<INatsKVStore, Task<T>> operation, CancellationToken cancellationToken)
        => NatsOwnCancellation.CallAsync(token => OnOpenBucketAsync(operation, token), cancellationToken);

    private async Task<T> OnOpenBucketAsync<T>(Func<INatsKVStore, Task<T>> operation, CancellationToken cancellationToken)
    {
        var store = await GetStoreAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            return await operation(store).ConfigureAwait(false);
        }
        catch (Exception ex) when (MayBeMissing(ex))
        {
            Forget(store);
        }

        try
        {
            return await operation(await GetStoreAsync(cancellationToken).ConfigureAwait(false)).ConfigureAwait(false);
        }
        catch (NatsJSPublishNoResponseException)
        {
            // The client hands one shared instance to every JetStream publish of the process, the application's own
            // included. What the channel notes on it (ChannelOutage) would then be noted on those as well.
            throw new NatsJSPublishNoResponseException();
        }
    }

    /// <summary>
    /// Whether the bucket may be gone. A read is told so. A write is not: nobody listens on the key's
    /// subject, so nobody answers. The same happens while the stream has no leader, and opening the
    /// bucket again tells the two apart. (Writes are conditional, so one whose answer was merely lost
    /// can be repeated.)
    /// </summary>
    private static bool MayBeMissing(Exception exception)
        => exception is NatsJSPublishNoResponseException or NatsJSApiException { Error.ErrCode: StreamNotFoundErrCode };

    private void Forget(INatsKVStore store)
    {
        // Only what the failed operation used: another caller may have opened the new bucket already.
        if (ReferenceEquals(Interlocked.CompareExchange(ref _store, null, store), store))
            Volatile.Write(ref _stream, null);
    }

    /// <summary>
    /// Creates <paramref name="key"/> only when absent: a revision-0 conditional write, made here
    /// rather than through NATS.Net's TryCreateAsync. The SDK's create answers ANY failure of its
    /// revision-0 write by re-reading the key and returning the read's outcome, so a real JetStream
    /// rejection — a value over the bucket's max value size, a full bucket with discard-new, a
    /// permission error — comes back as "key not found". Read as a conflict, it would make the save
    /// re-read and retry until it gives up with no cause attached.
    /// </summary>
    public Task<bool> TryCreateAsync(string key, string value, CancellationToken cancellationToken)
        => OnBucketAsync(store => TryCreateAsync(store, key, value, cancellationToken), cancellationToken);

    private async Task<bool> TryCreateAsync(INatsKVStore store, string key, string value, CancellationToken cancellationToken)
    {
        var created = await store.TryUpdateAsync(key, value, revision: 0, NatsChannelText.Utf8, cancellationToken).ConfigureAwait(false);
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
            return ConditionalWriteSucceeded(await store.TryUpdateAsync(key, value, current.Revision, NatsChannelText.Utf8, cancellationToken).ConfigureAwait(false));

        // A live value is the conflict; nothing at all means the key was purged between the write
        // and the read — a conflict the caller's re-read resolves.
        return false;
    }

    /// <summary>Runs the TryUpdateAsync operation.</summary>
    public Task<bool> TryUpdateAsync(string key, string value, ulong expectedRevision, CancellationToken cancellationToken)
        => OnBucketAsync(
            async store => ConditionalWriteSucceeded(
                await store.TryUpdateAsync(key, value, expectedRevision, NatsChannelText.Utf8, cancellationToken).ConfigureAwait(false)),
            cancellationToken);

    /// <summary>
    /// Only a revision mismatch is a conflict (<c>false</c>). NATS.Net returns every other failure of a
    /// conditional write inside the result as well — a server rejection, no stream response, a
    /// connection error. Collapsed to <c>false</c>, a real JetStream error would look like a lost
    /// optimistic race, be retried as one and be reported with no cause.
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
        var latest = await OnBucketAsync(_ => ReadLatestAsync(key, cancellationToken), cancellationToken).ConfigureAwait(false);
        return latest.Value is { } value ? new NatsKvEntry(value, latest.Revision) : null;
    }

    /// <summary>
    /// A leader that a network partition has cut off from its peers does not know that they have
    /// elected another one, and keeps answering reads until it steps down, about ten seconds later.
    /// What it finds is there; what it does not find may have been written since. So its "nothing"
    /// counts only while it leads, which it knows from the replicas it has just heard from.
    /// </summary>
    public async Task<NatsBucketLeader> CheckLeaderAsync(CancellationToken cancellationToken)
    {
        var stream = await NatsOwnCancellation.CallAsync(
            async token => await _kvContext.JetStreamContext.GetStreamAsync(StreamName, cancellationToken: token).ConfigureAwait(false), cancellationToken).ConfigureAwait(false);
        if (stream.Info?.Cluster is not { Replicas: { Count: > 0 } replicas } cluster)
            return NatsBucketLeader.Unreplicated;

        // The list leaves the leader out, and it counts for itself. A replica nobody has heard from yet
        // is reported as active zero nanoseconds ago.
        var heardFrom = 1 + replicas.Count(static replica => !replica.Offline && replica.Active > TimeSpan.Zero && replica.Active < ReplicaSilenceLimit);
        return !string.IsNullOrEmpty(cluster.Leader) && heardFrom > (replicas.Count + 1) / 2
            ? NatsBucketLeader.Confirmed
            : NatsBucketLeader.Unconfirmed;
    }

    // JetStream ApiError.ErrCode for "no message found" — the subject has no message at all.
    private const int NoMessageFoundErrCode = 10037;

    private const string OperationHeader = "KV-Operation";
    private const string MarkerReasonHeader = "Nats-Marker-Reason";

    /// <summary>
    /// The latest message on the key's subject, fetched with JetStream's message-get API
    /// (<c>$JS.API.STREAM.MSG.GET</c>), which only the stream's leader answers.
    /// <para>
    /// Not NATS.Net's <c>GetEntryAsync</c>: the client creates every KV stream with <c>AllowDirect</c>
    /// and reads it with Direct Get, which ANY replica of a replicated bucket may answer — including a
    /// follower that has not applied a write the leader already acknowledged. Recovery reads decide
    /// whether a delivery is acknowledged. A follower that has not seen a registration yet would answer
    /// "absent": the dispatcher would find no callback to run, and the transport would acknowledge the
    /// response while the registration stays armed with no payload left to deliver. Every read here is
    /// current or it fails, and a failure propagates, so the delivery stays retryable. The entry is
    /// read as the client reads it: its revision is the message's stream sequence, and a
    /// <c>KV-Operation</c> of <c>DEL</c> or <c>PURGE</c> — or, without one, a server
    /// <c>Nats-Marker-Reason</c> — marks the key deleted.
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
    public Task<bool> TryDeleteAsync(string key, ulong expectedRevision, CancellationToken cancellationToken)
        => OnBucketAsync(store => TryDeleteAsync(store, key, expectedRevision, cancellationToken), cancellationToken);

    private static async Task<bool> TryDeleteAsync(INatsKVStore store, string key, ulong expectedRevision, CancellationToken cancellationToken)
    {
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
        for (var reopened = false; ; reopened = true)
        {
            var store = await GetStoreAsync(cancellationToken).ConfigureAwait(false);
            await using var keys = store.GetKeysAsync(cancellationToken: cancellationToken).ConfigureAwait(false).GetAsyncEnumerator();
            bool found;
            try
            {
                // The first step creates the listing's consumer, which fails when the bucket is gone
                // (see OnBucketAsync).
                found = await keys.MoveNextAsync();
            }
            catch (Exception ex) when (!reopened && MayBeMissing(ex))
            {
                Forget(store);
                continue;
            }

            for (; found; found = await keys.MoveNextAsync())
                yield return keys.Current;

            yield break;
        }
    }

    /// <summary>
    /// Bounded number of marker purges in flight at once: one JetStream round trip each, so a
    /// serial pass over a busy bucket's markers would take many times longer than it needs to.
    /// </summary>
    private const int MarkerPurgeConcurrency = 8;

    /// <summary>
    /// Most markers that are kept in memory at once. The listing they come from is read to its end, or up to that many of
    /// them, before the first is purged, for the reason the scan's keys are (see
    /// <see cref="NatsRecoveryStateStore.ScanAsync"/>): the answers to the purges come over the same connection.
    /// </summary>
    private const int MarkersPerListing = 100_000;

    /// <summary>
    /// Removing a key's last registration writes a KV delete marker, and with <c>History = 1</c> that
    /// marker stays until the bucket's <c>MaxAge</c>. If nobody purged the markers, storage, server
    /// subject state and every watchdog scan (which walks them too) would grow with throughput ×
    /// RecoveryStateExpiry. Each marker is purged with a SEQUENCE-bounded subject purge: only the
    /// marker and anything older on its subject go, so a registration a waiter wrote under the same key
    /// after the marker always survives. (NATS.Net's own PurgeDeletesAsync purges the whole subject,
    /// which races with exactly that re-registration, and collects every marker into memory before
    /// purging any.)
    /// </summary>
    public async Task<long> PurgeDeleteMarkersAsync(TimeSpan olderThan, CancellationToken cancellationToken)
    {
        var store = await GetStoreAsync(cancellationToken).ConfigureAwait(false);
        var stream = StreamName;
        var subjectPrefix = "$KV." + _options.RecoveryBucket + ".";
        // Marker timestamps are the server's; the threshold dwarfs any clock skew between the two.
        var cutoff = DateTimeOffset.UtcNow - olderThan;
        long purged = 0;
        while (true)
        {
            var markers = new List<(string Key, ulong Revision)>();
            await foreach (var marker in StaleDeleteMarkersAsync(store, cutoff, cancellationToken).ConfigureAwait(false))
            {
                markers.Add(marker);
                if (markers.Count == MarkersPerListing)
                    break;
            }

            var before = purged;
            await Parallel.ForEachAsync(
                markers,
                new ParallelOptions { MaxDegreeOfParallelism = MarkerPurgeConcurrency, CancellationToken = cancellationToken },
                async (marker, token) =>
                {
                    var response = await _kvContext.JetStreamContext.PurgeStreamAsync(
                        stream,
                        new StreamPurgeRequest { Filter = subjectPrefix + marker.Key, Seq = marker.Revision + 1 },
                        token).ConfigureAwait(false);
                    Interlocked.Add(ref purged, response.Purged);
                }).ConfigureAwait(false);

            // The next listing begins behind the markers that are gone. One that has purged nothing would find them again.
            if (markers.Count < MarkersPerListing || purged == before)
                return purged;
        }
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
        await foreach (var entry in store.WatchAsync(NatsUtf8PrimitivesSerializer<int>.Default, opts, cancellationToken).ConfigureAwait(false))
        {
            if (entry.Operation is NatsKVOperation.Del or NatsKVOperation.Purge && entry.Created <= cutoff)
                yield return (entry.Key, entry.Revision);

            if (entry.Delta == 0)
                yield break;
        }
    }

    private async ValueTask<INatsKVStore> GetStoreAsync(CancellationToken cancellationToken)
    {
        while (true)
        {
            if (Volatile.Read(ref _store) is { } store)
                return store;

            // Whoever waited for another caller's attempt takes what that one opened, unless it has
            // been forgotten again since.
            INatsKVStore? opened = null;
            var tried = false;
            await _openGate.RunAsync(
                () => Volatile.Read(ref _store) is not null,
                async token =>
                {
                    tried = true;
                    opened = await OpenOrCreateStoreAsync(token).ConfigureAwait(false);
                    Volatile.Write(ref _store, opened);
                },
                cancellationToken).ConfigureAwait(false);
            if (tried)
                return opened!;
        }
    }

    /// <summary>
    /// The bucket's backing stream (<c>KV_{RecoveryBucket}</c>), for the leader-served reads of
    /// <see cref="ReadLatestAsync"/>. Resolved after the bucket is opened or created, and only once
    /// that succeeded: a failed lookup is retried by the next read.
    /// </summary>
    private async ValueTask<INatsJSStream> GetStreamAsync(CancellationToken cancellationToken)
    {
        while (true)
        {
            if (Volatile.Read(ref _stream) is { } stream)
                return stream;

            await GetStoreAsync(cancellationToken).ConfigureAwait(false);
            INatsJSStream? resolved = null;
            var tried = false;
            await _openGate.RunAsync(
                () => Volatile.Read(ref _stream) is not null,
                async token =>
                {
                    tried = true;
                    resolved = await _kvContext.JetStreamContext.GetStreamAsync(StreamName, cancellationToken: token).ConfigureAwait(false);
                    Volatile.Write(ref _stream, resolved);
                },
                cancellationToken).ConfigureAwait(false);
            if (tried)
                return resolved!;
        }
    }

    /// <summary>
    /// Opens the recovery bucket, creating it only when it does not exist. JetStream answers a create
    /// whose configuration differs from the live bucket with 10058 "stream name already in use with a
    /// different configuration". With a create on every first use, raising
    /// <see cref="AsyncResponseChannelOptions.RecoveryStateExpiry"/> or
    /// <see cref="NatsAsyncResponseChannelOptions.RecoveryBucketReplicas"/>, or an operator
    /// pre-creating the bucket with its own replica count, would fail every save and every
    /// lost-subscriber read: a full channel outage after a routine configuration change. An existing
    /// bucket is used as it is; drift that matters is reported, never overwritten (the transport's
    /// streams follow the same rule).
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
                var created = await _kvContext.CreateStoreAsync(
                    new NatsKVConfig(_options.RecoveryBucket)
                    {
                        MaxAge = _options.RecoveryStateExpiry,
                        History = 1,
                        NumberOfReplicas = _options.RecoveryBucketReplicas
                    },
                    cancellationToken).ConfigureAwait(false);
                if (_openedBefore)
                {
                    SafeLog.Try((Logger: _logger, Bucket: _options.RecoveryBucket), static state => state.Logger?.LogWarning(
                        "The NATS recovery bucket {Bucket} was gone; created it again. The registrations it held are lost: waits that are still running go on, but a response whose waiter's process has ended since finds nothing to recover.",
                        state.Bucket));
                }

                _openedBefore = true;
                return created;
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

        // Once: a write that nobody answers opens the bucket again, and may do so every time.
        if (!_openedBefore)
            await ReportDriftAsync(existing, cancellationToken).ConfigureAwait(false);

        _openedBefore = true;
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
    /// Advisory: a bucket whose configuration cannot be read is used regardless, and so is one whose
    /// report a logging provider refuses (this runs before the opened bucket is kept).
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
            SafeLog.Try(() => _logger.LogDebug(ex, "Could not read the configuration of the NATS recovery bucket {Bucket}; skipping its drift check.", _options.RecoveryBucket));
            return;
        }

        // MaxAge is the bucket's garbage-collection ceiling. Below RecoveryStateExpiry it silently
        // shortens recovery: a registration is collected before its own expiry, and a response
        // arriving after that finds no callback to resume or fail the flow.
        if (config.MaxAge > TimeSpan.Zero && config.MaxAge < _options.RecoveryStateExpiry)
        {
            SafeLog.Try(() => _logger.LogWarning(
                "The NATS recovery bucket {Bucket} already exists with max age {MaxAge}, shorter than RecoveryStateExpiry ({RecoveryStateExpiry}): registrations are collected before they expire, so a response arriving later than {MaxAge} finds no recovery callback. " +
                "An existing bucket is never modified by this library — raise the bucket's max age, or lower RecoveryStateExpiry.",
                _options.RecoveryBucket,
                config.MaxAge,
                _options.RecoveryStateExpiry,
                config.MaxAge));
        }

        if (config.NumReplicas != _options.RecoveryBucketReplicas)
        {
            SafeLog.Try(() => _logger.LogWarning(
                "The NATS recovery bucket {Bucket} already exists with {Replicas} replica(s); RecoveryBucketReplicas is {DesiredReplicas}. " +
                "An existing bucket is never modified by this library — apply the change to the bucket yourself, or align the option with it.",
                _options.RecoveryBucket,
                config.NumReplicas,
                _options.RecoveryBucketReplicas));
        }
    }
}
