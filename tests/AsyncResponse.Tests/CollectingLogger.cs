using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Xunit;

namespace AsyncResponse.Tests;

/// <summary>
/// The one log-capturing test logger: records every rendered message together with its attached
/// exception, so a test can await a background loop's retry (<see cref="WaitForAsync"/>) instead of
/// sleeping, or pin WHICH failure was logged (<see cref="Entries"/>) instead of only that something
/// was. Usable directly where a plain <see cref="ILogger"/> is wanted, or through
/// <see cref="For{T}"/> where a typed <see cref="ILogger{T}"/> is required. Replaces four
/// near-identical private copies that had drifted apart across the coverage suites.
/// </summary>
internal sealed class CollectingLogger : ILogger
{
    private readonly List<(LogLevel Level, string Message, Exception? Exception)> _entries = [];
    private readonly object _gate = new();

    public IReadOnlyList<string> Messages
    {
        get { lock (_gate) return _entries.Select(entry => entry.Message).ToArray(); }
    }

    /// <summary>Message + attached exception — lets a test pin WHICH failure was logged.</summary>
    public IReadOnlyList<(string Message, Exception? Exception)> Entries
    {
        get { lock (_gate) return _entries.Select(entry => (entry.Message, entry.Exception)).ToArray(); }
    }

    /// <summary>Message + level: what an alert goes by.</summary>
    public IReadOnlyList<(LogLevel Level, string Message)> Levels
    {
        get { lock (_gate) return _entries.Select(entry => (entry.Level, entry.Message)).ToArray(); }
    }

    public ILogger<T> For<T>() => new Typed<T>(this);

    /// <summary>Polls until a loop has logged <paramref name="fragment"/>, or fails the test.</summary>
    public async Task WaitForAsync(string fragment, int occurrences = 1)
    {
        var deadline = DateTime.UtcNow.AddSeconds(30);
        while (DateTime.UtcNow < deadline)
        {
            if (Messages.Count(message => message.Contains(fragment, StringComparison.Ordinal)) >= occurrences)
                return;
            await Task.Delay(15);
        }

        Assert.Fail($"Timed out waiting for a log message containing '{fragment}'. Saw: {string.Join(" | ", Messages)}");
    }

    public IDisposable? BeginScope<TState>(TState state) where TState : notnull => NullLogger.Instance.BeginScope(state);

    // Debug stays enabled so IsEnabled-guarded debug paths in the code under test are taken too.
    public bool IsEnabled(LogLevel logLevel) => true;

    public void Log<TState>(
        LogLevel logLevel,
        EventId eventId,
        TState state,
        Exception? exception,
        Func<TState, Exception?, string> formatter)
        => Add(logLevel, formatter(state, exception), exception);

    /// <summary>
    /// When set, a logged message containing this fragment throws instead of being recorded — the
    /// realistic way to make a subscriber attempt escape at a chosen point (a throwing logger
    /// provider), while still collecting everything else the run logs.
    /// </summary>
    public string? ThrowOnMessageContaining { get; set; }

    /// <summary>
    /// Runs synchronously on the logging call's own thread and ExecutionContext as each message is
    /// recorded — how a test observes the ambient state (Activity, transaction, AsyncLocals) a
    /// background loop runs under.
    /// </summary>
    public Action<string>? OnMessage { get; set; }

    private void Add(LogLevel level, string message, Exception? exception)
    {
        lock (_gate) _entries.Add((level, message, exception));
        OnMessage?.Invoke(message);

        if (ThrowOnMessageContaining is { } fragment && message.Contains(fragment, StringComparison.OrdinalIgnoreCase))
            throw new InvalidOperationException("logger exploded");
    }

    private sealed class Typed<T>(CollectingLogger owner) : ILogger<T>
    {
        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => NullLogger.Instance.BeginScope(state);

        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(
            LogLevel logLevel,
            EventId eventId,
            TState state,
            Exception? exception,
            Func<TState, Exception?, string> formatter)
            => owner.Add(logLevel, formatter(state, exception), exception);
    }
}
