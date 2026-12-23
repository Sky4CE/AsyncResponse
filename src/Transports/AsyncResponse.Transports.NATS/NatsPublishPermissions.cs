using NATS.Client.Core;
using System.Collections.Concurrent;

namespace AsyncResponse.Transports.NATS;

/// <summary>The server does not let the connection's user publish to a subject this transport needs.</summary>
internal sealed class NatsPublishForbiddenException(string subject)
    : NatsException($"The NATS user may not publish to '{subject}'.");

/// <summary>
/// Ends a call that the server refuses for a missing permission. nats-server does not answer such a call:
/// it reports an error on the connection, which the client raises as an event. The call itself waits for
/// its answer until it times out, and then looks like one that a stream without a leader left unanswered.
/// </summary>
internal sealed class NatsPublishPermissions : IDisposable
{
    // nats-server's text, before the quoted subject.
    private const string Refused = "Permissions Violation for Publish to ";

    private readonly INatsConnection _connection;

    // One per subject that is being published to. The calls on one subject share it: the error names the
    // subject, not the message, and it holds for all of them.
    private readonly ConcurrentDictionary<string, CancellationTokenSource> _refusals = new(StringComparer.Ordinal);

    public NatsPublishPermissions(INatsConnection connection)
    {
        _connection = connection;
        _connection.ServerError += OnServerErrorAsync;
    }

    /// <summary>Runs <paramref name="call"/>, which publishes to <paramref name="subject"/>, and ends it with a <see cref="NatsPublishForbiddenException"/> when the server refuses it.</summary>
    public async Task<T> CallAsync<T>(string subject, Func<CancellationToken, Task<T>> call, CancellationToken cancellationToken)
    {
        var refusal = _refusals.GetOrAdd(subject, static _ => new CancellationTokenSource());
        using var ended = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, refusal.Token);
        try
        {
            return await call(ended.Token).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (refusal.IsCancellationRequested && !cancellationToken.IsCancellationRequested)
        {
            throw new NatsPublishForbiddenException(subject);
        }
    }

    private ValueTask OnServerErrorAsync(object? sender, NatsServerErrorEventArgs args)
    {
        // Taken out, so that the next call asks the server again: a permission can be granted while the
        // connection is open.
        if (args.Error.StartsWith(Refused, StringComparison.Ordinal) && _refusals.TryRemove(args.Error[Refused.Length..].Trim('"'), out var refusal))
            _ = refusal.CancelAsync(); // not awaited: the client raises its events one after another
        return ValueTask.CompletedTask;
    }

    /// <summary>Lets go of the connection, which is the application's and can outlive the host.</summary>
    public void Dispose() => _connection.ServerError -= OnServerErrorAsync;
}
