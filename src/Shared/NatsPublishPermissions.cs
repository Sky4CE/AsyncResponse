using NATS.Client.Core;
using System.Collections.Concurrent;

// Linked into the NATS channel and the NATS transport, which are packages of their own. Each has the types in
// its own namespace, so that code which sees both packages can name either.
#if NATS_CHANNEL
namespace AsyncResponse.Channels.NATS;
#else
namespace AsyncResponse.Transports.NATS;
#endif

/// <summary>The server does not let the connection's user publish to a subject this package needs.</summary>
internal sealed class NatsPublishForbiddenException(string subject)
    : NatsException($"The NATS user may not publish to '{subject}'. Grant it that permission.");

/// <summary>
/// Ends a call that the server refuses for a missing permission. nats-server does not answer such a call:
/// it reports an error on the connection, which the client raises as an event. The call itself waits for
/// its answer until it times out, and then looks like one that was only left unanswered.
/// </summary>
internal sealed class NatsPublishPermissions : IDisposable
{
    // nats-server's text, before the quoted subject.
    private const string Refused = "Permissions Violation for Publish to ";

    private readonly INatsConnection _connection;

    // The calls under way, each with the subject it publishes to.
    private readonly ConcurrentDictionary<CancellationTokenSource, string> _calls = new();

    public NatsPublishPermissions(INatsConnection connection)
    {
        _connection = connection;
        _connection.ServerError += OnServerErrorAsync;
    }

    /// <summary>Runs <paramref name="call"/>, which publishes to <paramref name="subject"/>, and ends it with a <see cref="NatsPublishForbiddenException"/> when the server refuses it.</summary>
    public async Task<T> CallAsync<T>(string subject, Func<CancellationToken, Task<T>> call, CancellationToken cancellationToken)
    {
        using var ended = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        _calls[ended] = subject;
        try
        {
            return await call(ended.Token).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (ended.IsCancellationRequested && !cancellationToken.IsCancellationRequested)
        {
            throw new NatsPublishForbiddenException(subject);
        }
        finally
        {
            _calls.TryRemove(ended, out _);
        }
    }

    /// <inheritdoc cref="CallAsync{T}"/>
    public async Task CallAsync(string subject, Func<CancellationToken, Task> call, CancellationToken cancellationToken)
        => await CallAsync(
            subject,
            async token =>
            {
                await call(token).ConfigureAwait(false);
                return true;
            },
            cancellationToken).ConfigureAwait(false);

    private ValueTask OnServerErrorAsync(object? sender, NatsServerErrorEventArgs args)
    {
        if (!args.Error.StartsWith(Refused, StringComparison.Ordinal))
            return ValueTask.CompletedTask;

        // The error names the subject, not the message, and it holds for every call on that subject.
        var refused = args.Error[Refused.Length..].Trim('"');
        foreach (var (call, subject) in _calls)
        {
            if (subject == refused)
                _ = EndAsync(call); // not awaited: the client raises its events one after another
        }

        return ValueTask.CompletedTask;
    }

    private static async Task EndAsync(CancellationTokenSource call)
    {
        try
        {
            await call.CancelAsync().ConfigureAwait(false);
        }
        catch (ObjectDisposedException)
        {
            // It has ended by itself in the meantime.
        }
    }

    /// <summary>Lets go of the connection, which is the application's and can outlive the host.</summary>
    public void Dispose() => _connection.ServerError -= OnServerErrorAsync;
}
