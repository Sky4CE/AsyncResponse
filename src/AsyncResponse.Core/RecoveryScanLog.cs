using Microsoft.Extensions.Logging;

namespace AsyncResponse;

/// <summary>
/// Stands in for the logger of a recovery store while the store scans. A store has a line for each registration that it
/// cannot read, and a scan can meet any number of them: once a deploy has raised the schema version, every new one is such
/// a registration for the hosts that still run the old version. Here the lines are counted, and the first few become one
/// Warning, written when the scan ends, however it ends.
/// </summary>
/// <param name="_logger">The logger of the store.</param>
internal sealed class RecoveryScanLog(ILogger _logger) : ILogger, IDisposable
{
    private const int MaxQuoted = 5;

    // Its own lock too: a store may read several registrations at the same time.
    private readonly List<string> _first = [];
    private Exception? _firstError;
    private int _count;

    /// <inheritdoc />
    public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
    {
        lock (_first)
        {
            if (_count++ >= MaxQuoted)
                return;

            _firstError ??= exception;
            _first.Add(formatter(state, exception));
        }
    }

    /// <inheritdoc />
    public bool IsEnabled(LogLevel logLevel) => _logger.IsEnabled(logLevel);

    /// <inheritdoc />
    public IDisposable? BeginScope<TState>(TState state)
        where TState : notnull
        => null;

    /// <summary>Writes the Warning, if there was anything. Never throws: the scan may be ending with an exception of its own.</summary>
    public void Dispose()
    {
        lock (_first)
        {
            if (_count == 0)
                return;

            SafeLog.Try((Logger: _logger, Error: _firstError, Count: _count, First: _first), static state => state.Logger.LogWarning(
                state.Error,
                "A scan has left out {Count} recovery state(s) that this host cannot use. The first of them: {First}",
                state.Count,
                string.Join(' ', state.First)));
        }
    }
}
