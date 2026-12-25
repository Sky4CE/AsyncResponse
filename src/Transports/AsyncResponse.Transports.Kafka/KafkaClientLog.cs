using Confluent.Kafka;
using Microsoft.Extensions.Logging;
using System.Collections.Concurrent;

namespace AsyncResponse.Transports.Kafka;

/// <summary>
/// Passes on what the client library logs, at its own level. Left alone it writes to stderr, where a line has no level and no
/// category that an alert could go by, and some things are said nowhere else: a commit that failed, a session that was lost, an
/// offset that was not there any more. Called on threads of the client.
/// </summary>
internal sealed class KafkaClientLog(ILogger logger)
{
    /// <summary>
    /// A line of one kind once a minute: without a broker the client writes several of them a second, no two of them alike.
    /// </summary>
    private readonly ConcurrentDictionary<(string Client, string Facility, SyslogLevel Level), Throttle> _written = new();

    /// <summary>
    /// Passes on a line of <paramref name="client"/>: the producer, the consumer of one role, the admin client. Not the client's
    /// own name, which changes when it is rebuilt.
    /// </summary>
    public void Write(string client, LogMessage line)
    {
        // The client writes debug lines only when the application has asked for them, and then it wants every one.
        if (line.Level is not SyslogLevel.Debug
            && !_written.GetOrAdd((client, line.Facility, line.Level), static _ => new Throttle(TimeSpan.FromMinutes(1))).TryPass())
        {
            return;
        }

        SafeLog.Try((Logger: logger, Client: client, Line: line), static state =>
        {
            var level = LevelOf(state.Line);
            if (state.Logger.IsEnabled(level))
            {
                state.Logger.Log(
                    level,
                    "Kafka {Client} ({Facility}): {Message}",
                    state.Client,
                    state.Line.Facility,
                    DiagnosticText.EscapedExcerpt(state.Line.Message ?? string.Empty, 1024));
            }
        });
    }

    private static LogLevel LevelOf(LogMessage line) => line.Level switch
    {
        SyslogLevel.Emergency or SyslogLevel.Alert or SyslogLevel.Critical => LogLevel.Critical,

        // A connection that has failed. The client tells its error callback the same, which logs it as a warning: every restart
        // of a broker ends connections.
        SyslogLevel.Error or SyslogLevel.Warning when line.Facility == "FAIL" => LogLevel.Debug,
        SyslogLevel.Error => LogLevel.Error,
        SyslogLevel.Warning => LogLevel.Warning,
        SyslogLevel.Debug => LogLevel.Debug,
        _ => LogLevel.Information
    };
}
