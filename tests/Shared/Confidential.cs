using Microsoft.Extensions.Logging;
using System.Collections;
using System.Collections.Concurrent;
using System.Text;

namespace AsyncResponse.Conformance;

/// <summary>
/// The word that the shared suites put into every body they send: the arguments of jobs, responses, flow input, and
/// the ambient context that travels beside them. The library logs no message body, at any level (docs/security.md), so
/// no log line may have it. Each harness looks at all that is logged, from Trace on, and fails the test at its
/// disposal (<see cref="BodyWatch"/>).
/// </summary>
internal static class Confidential
{
    /// <summary>Letters and a dash: nothing that writes a body into a log changes them.</summary>
    public const string Marker = "conformance-secret";
}

/// <summary>
/// Puts <see cref="Confidential.Marker"/> into the context of every job and recovery registration: into the value of
/// an entry and into its name, which is the application's as well.
/// </summary>
internal sealed class ConfidentialPropagator : IAsyncResponseContextPropagator
{
    /// <inheritdoc />
    public void Capture(IDictionary<string, string> carrier) => carrier[$"{Confidential.Marker}-name"] = Confidential.Marker;

    /// <inheritdoc />
    public IDisposable Restore(IReadOnlyDictionary<string, string> carrier) => Nothing.Instance;

    private sealed class Nothing : IDisposable
    {
        public static readonly Nothing Instance = new();

        public void Dispose()
        {
        }
    }
}

/// <summary>Looks at everything that one harness logs for <see cref="Confidential.Marker"/>.</summary>
internal sealed class BodyWatch
{
    private readonly ConcurrentQueue<string> _leaks = new();

    /// <summary>
    /// Looks at one line. A log sink may write more of it than its text: the values by themselves, and the exception
    /// with its data.
    /// </summary>
    public void Look(string category, LogLevel level, string text, object? state, Exception? exception)
        => Look($"{level} {category}", [text, .. ValuesOf(state), .. TextsOf(exception)]);

    /// <summary>Looks at a scope, which a log sink writes with every line inside it.</summary>
    public void LookAtScope(string category, object state)
        => Look($"A scope of {category}", [state.ToString() ?? string.Empty, .. ValuesOf(state)]);

    private void Look(string where, string[] written)
    {
        if (written.FirstOrDefault(static part => part.Contains(Confidential.Marker, StringComparison.Ordinal)) is { } leak)
            _leaks.Enqueue($"{where}: {leak}");
    }

    /// <summary>What to hold against the test, or <c>null</c> when no line gave a body away.</summary>
    public string? Verdict()
    {
        const int shown = 5;
        var leaks = _leaks.Distinct(StringComparer.Ordinal).ToArray();
        return leaks.Length == 0
            ? null
            : $"a message body is in the log, which the library promises never to happen at any level: {leaks.Length} different line(s)" +
              string.Concat(leaks.Take(shown).Select(static leak => $"{Environment.NewLine}  {(leak.Length <= 1000 ? leak : leak[..1000])}"));
    }

    private static IEnumerable<string> ValuesOf(object? state)
        => state is IEnumerable<KeyValuePair<string, object?>> values
            ? values.Select(static entry => entry.Value switch
            {
                byte[] bytes => Encoding.UTF8.GetString(bytes),
                ReadOnlyMemory<byte> bytes => Encoding.UTF8.GetString(bytes.Span),
                var value => value?.ToString() ?? string.Empty
            })
            : [];

    private static List<string> TextsOf(Exception? exception)
    {
        var texts = new List<string>();
        try
        {
            if (exception is not null)
                texts.Add(exception.ToString());
            for (var at = exception; at is not null; at = at.InnerException)
            {
                foreach (DictionaryEntry entry in at.Data)
                    texts.Add($"{entry.Key}: {entry.Value}");
            }
        }
        catch (Exception)
        {
            // Its own getters throw, so a log sink gets no more out of it either.
        }

        return texts;
    }
}
