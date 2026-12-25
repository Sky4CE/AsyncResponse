using NATS.Client.Core;

namespace AsyncResponse.Channels.NATS;

/// <summary>The server does not let the connection's user subscribe to a wait's response subject.</summary>
internal sealed class NatsSubscriptionForbiddenException(string subject)
    : NatsException($"The NATS user may not subscribe to '{subject}'. Grant it that permission.");

/// <summary>The server does not let this connection have any more subscriptions.</summary>
internal sealed class NatsSubscriptionLimitException()
    : NatsException("The NATS server refused a subscription, because this connection has as many as its max_subscriptions allows. Each wait in this process needs one. Raise the limit, or spread the waits over more hosts.");

/// <summary>
/// Notices the subscriptions the server refuses. nats-server does not answer such a request: it reports an error
/// on the connection, and the client goes on as if it were subscribed. The wait would never hear its response,
/// while NATS tells the publisher that nobody listens.
/// </summary>
internal sealed class NatsSubscriptionRefusals : IDisposable
{
    // nats-server's texts. The first is followed by the subject in quotes, and sometimes by more. The second names no
    // subject; the client looks for it in capital letters and does not recognise it.
    private const string Forbidden = "Permissions Violation for Subscription to \"";
    private const string LimitReached = "maximum subscriptions exceeded";

    private readonly INatsConnection _connection;
    private readonly Action<string> _onUnclaimedLimit;
    private readonly Action<string>? _onOtherSubject;
    private readonly object _gate = new();
    private readonly Dictionary<string, List<Watch>> _bySubject = new(StringComparer.Ordinal);
    private readonly HashSet<Watch> _registering = [];

    /// <param name="connection">The connection whose errors are listened to.</param>
    /// <param name="onUnclaimedLimit">Told, with the server's text, that the limit was reached while no wait was being registered.</param>
    /// <param name="onOtherSubject">Told of each refused subject that is none of a wait's, such as the inbox of the connection.</param>
    public NatsSubscriptionRefusals(INatsConnection connection, Action<string> onUnclaimedLimit, Action<string>? onOtherSubject = null)
    {
        _connection = connection;
        _onUnclaimedLimit = onUnclaimedLimit;
        _onOtherSubject = onOtherSubject;
        _connection.ServerError += OnServerErrorAsync;
    }

    /// <summary>
    /// Watches the subscription to <paramref name="subject"/>, from before it is requested until the result is
    /// disposed: the client requests it again after every reconnect, and a server can end one whose permission was
    /// withdrawn. <paramref name="onRefused"/> must not block.
    /// </summary>
    public Watch Begin(string subject, Action<NatsException> onRefused)
    {
        var watch = new Watch(this, subject, onRefused);
        lock (_gate)
        {
            if (!_bySubject.TryGetValue(subject, out var watches))
                _bySubject[subject] = watches = [];
            watches.Add(watch);
            _registering.Add(watch);
        }

        return watch;
    }

    private ValueTask OnServerErrorAsync(object? sender, NatsServerErrorEventArgs args)
    {
        Watch[] refused = [];
        NatsException? refusal = null;
        if (args.Error.StartsWith(Forbidden, StringComparison.Ordinal) && args.Error.IndexOf('"', Forbidden.Length) is > 0 and var end)
        {
            var subject = args.Error[Forbidden.Length..end];
            lock (_gate)
                refused = _bySubject.TryGetValue(subject, out var watches) ? [.. watches] : [];
            refusal = new NatsSubscriptionForbiddenException(subject);
            if (refused.Length == 0)
                _onOtherSubject?.Invoke(subject);
        }
        else if (args.Error.Contains(LimitReached, StringComparison.OrdinalIgnoreCase))
        {
            // It can be any of those whose registration is under way. None of them has triggered anything yet,
            // so all of them fail.
            lock (_gate)
                refused = [.. _registering];
            refusal = new NatsSubscriptionLimitException();
            if (refused.Length == 0)
                _onUnclaimedLimit(args.Error);
        }

        foreach (var watch in refused)
            watch.OnRefused(refusal!);

        return ValueTask.CompletedTask;
    }

    /// <summary>Lets go of the connection, which is the application's and can outlive the host.</summary>
    public void Dispose() => _connection.ServerError -= OnServerErrorAsync;

    /// <summary>One subscription that is watched.</summary>
    public sealed class Watch(NatsSubscriptionRefusals owner, string subject, Action<NatsException> onRefused) : IDisposable
    {
        internal void OnRefused(NatsException refusal) => onRefused(refusal);

        /// <summary>The wait is registered: an error that names no subject is not about it any more.</summary>
        public void Registered()
        {
            lock (owner._gate)
                owner._registering.Remove(this);
        }

        /// <summary>Ends the watch.</summary>
        public void Dispose()
        {
            lock (owner._gate)
            {
                owner._registering.Remove(this);
                if (owner._bySubject.TryGetValue(subject, out var watches) && watches.Remove(this) && watches.Count == 0)
                    owner._bySubject.Remove(subject);
            }
        }
    }
}
