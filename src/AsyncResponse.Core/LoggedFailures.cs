using System.Runtime.CompilerServices;

namespace AsyncResponse;

/// <summary>
/// Remembers which exceptions stand in the log already, with their stack. The flow engine logs a failed attempt of a run,
/// because only it knows the step and the number of the attempt, and lets the exception go on to the transport. The
/// ingress, which it passes on the way, then adds what it knows itself and leaves the stack out.
/// </summary>
internal static class LoggedFailures
{
    private static readonly ConditionalWeakTable<Exception, object> _logged = new();
    private static readonly object _mark = new();

    /// <summary>Notes that <paramref name="failure"/> has just been logged, on its way out of the engine.</summary>
    public static void Add(Exception failure) => _logged.AddOrUpdate(failure, _mark);

    /// <summary>
    /// Whether <paramref name="failure"/> has been logged on this way. Asked once: an instance that the application keeps
    /// and throws again has to be logged again.
    /// </summary>
    public static bool Take(Exception failure) => _logged.Remove(failure);
}
