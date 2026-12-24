using System.Diagnostics;

namespace AsyncResponse;

/// <summary>Lets something through at most once per <paramref name="interval"/>. By a monotonic clock, so a step of the system's clock changes nothing.</summary>
internal sealed class Throttle(TimeSpan interval)
{
    private long _last; // 0: never

    /// <summary><c>true</c> for the first caller, and for one caller per interval after that.</summary>
    public bool TryPass()
    {
        var now = Stopwatch.GetTimestamp();
        var last = Interlocked.Read(ref _last);
        if (last != 0 && Stopwatch.GetElapsedTime(last, now) < interval)
            return false;

        return Interlocked.CompareExchange(ref _last, now == 0 ? 1 : now, last) == last;
    }
}
