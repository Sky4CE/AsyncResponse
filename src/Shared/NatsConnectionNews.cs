using Microsoft.Extensions.Logging;
using NATS.Client.Core;

// Linked into the NATS channel and the NATS transport, see NatsPublishPermissions.cs.
#if NATS_CHANNEL
namespace AsyncResponse.Channels.NATS;
#else
namespace AsyncResponse.Transports.NATS;
#endif

/// <summary>
/// Says when the application's NATS connection is lost, once a minute while it is away, and when it is back. NATS.Net
/// looks for the server for as long as it takes and keeps the calls waiting meanwhile, so nothing fails that would tell,
/// and its own log is off unless the application sets <c>NatsOpts.LoggerFactory</c>. The same for a first connection that
/// does not come about, where somebody waits for it (<see cref="NoteWaiting"/>).
/// </summary>
/// <remarks>
/// It follows the client's events: a connection was lost, an attempt to replace it has failed (one every few seconds), a
/// connection is open. Disposing it lets go of the connection, which is the application's and can outlive the host; so a
/// host that stops is no news.
/// </remarks>
internal sealed class NatsConnectionNews : IDisposable
{
#if NATS_CHANNEL
    private const string Owner = "channel";
    private const string Meanwhile = "Until it is back, the waits of this process hear no responses. A response that is published here, and a wait that begins, wait up to 30 seconds for it and then fail.";
#else
    private const string Owner = "transport";
    private const string Meanwhile = "Until it is back, this process takes no jobs and no responses from NATS, and what it publishes waits for the connection or fails.";
#endif

    /// <summary>The least time between two warnings, also when the connection is lost again and again.</summary>
    internal static readonly TimeSpan Pause = TimeSpan.FromMinutes(1);

    private readonly INatsConnection _connection;
    private readonly ILogger? _logger;
    private readonly TimeProvider _clock;

    private readonly object _gate = new();
    private long? _lostAt; // null while the connection is there
    private long? _warnedAt;
    private bool _warned; // of this outage
    private bool _neverOpen; // as far as anybody knows here

    public NatsConnectionNews(INatsConnection connection, ILogger? logger, TimeProvider? clock = null)
    {
        _connection = connection;
        _logger = logger;
        _clock = clock ?? TimeProvider.System;
        _connection.ConnectionDisconnected += OnAwayAsync;
        _connection.ReconnectFailed += OnAwayAsync;
        _connection.ConnectionOpened += OnOpenedAsync;
    }

    /// <summary>
    /// The connection is lost, or could not be replaced. The latter can be the first to tell: the connection may have
    /// been lost before anybody listened here.
    /// </summary>
    private ValueTask OnAwayAsync(object? sender, NatsEventArgs args)
    {
        NoteAway(args.Message);
        return ValueTask.CompletedTask;
    }

    /// <summary>
    /// To be called while somebody waits for the connection. Until the client has had its first one, it raises no event.
    /// </summary>
    public void NoteWaiting()
    {
        if (_connection.ConnectionState is not NatsConnectionState.Open)
            NoteAway(lost: null);
    }

    /// <param name="lost">The server whose connection is lost; <c>null</c> when nobody knows of one that was there.</param>
    private void NoteAway(string? lost)
    {
        var now = _clock.GetTimestamp();
        TimeSpan away;
        bool begins;
        lock (_gate)
        {
            _neverOpen |= lost is null && _lostAt is null;
            _lostAt ??= now;
            if (_warnedAt is { } last && _clock.GetElapsedTime(last, now) < Pause)
                return;

            _warnedAt = now;
            begins = !_warned && _lostAt == now;
            _warned = true;
            away = _clock.GetElapsedTime(_lostAt.Value, now);
        }

        if (!begins)
        {
            SafeLog.Try((Logger: _logger, Away: away), static state => state.Logger?.LogWarning(
                "The NATS connection that the NATS {Owner} uses has been away for {Away}. {Meanwhile}",
                Owner,
                state.Away,
                Meanwhile));
        }
        else if (lost is null)
        {
            SafeLog.Try(_logger, static logger => logger?.LogWarning(
                "The NATS connection that the NATS {Owner} uses is not there yet, and NATS.Net goes on trying. Is the server reachable, and does it accept the login? {Meanwhile}",
                Owner,
                Meanwhile));
        }
        else
        {
            SafeLog.Try((Logger: _logger, Server: lost), static state => state.Logger?.LogWarning(
                "The NATS connection that the NATS {Owner} uses is lost ({Server}). {Meanwhile}",
                Owner,
                DiagnosticText.EscapedExcerpt(state.Server, 255),
                Meanwhile));
        }
    }

    private ValueTask OnOpenedAsync(object? sender, NatsEventArgs args)
    {
        TimeSpan away;
        bool first;
        lock (_gate)
        {
            // The first connection opens too, and a short outage behind another one was not mentioned.
            var mentioned = _warned;
            var lostAt = _lostAt;
            first = _neverOpen;
            (_warned, _lostAt, _neverOpen) = (false, null, false);
            if (!mentioned || lostAt is not { } since)
                return ValueTask.CompletedTask;

            away = _clock.GetElapsedTime(since);
        }

        SafeLog.Try((Logger: _logger, args.Message, Away: away, State: first ? "open" : "back"), static state => state.Logger?.LogInformation(
            "The NATS connection that the NATS {Owner} uses is {State} ({Server}), after {Away}.",
            Owner,
            state.State,
            DiagnosticText.EscapedExcerpt(state.Message, 255),
            state.Away));
        return ValueTask.CompletedTask;
    }

    /// <inheritdoc/>
    public void Dispose()
    {
        _connection.ConnectionDisconnected -= OnAwayAsync;
        _connection.ReconnectFailed -= OnAwayAsync;
        _connection.ConnectionOpened -= OnOpenedAsync;
    }
}
