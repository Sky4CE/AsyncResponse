using AsyncResponse.Testing;
using Xunit;

namespace AsyncResponse.Tests;

/// <summary>
/// Lets a publish of the Redis channel wait on a virtual clock. While nobody can tell who is live it asks again every
/// second, so the clock is only moved once such a pause has begun.
/// </summary>
internal static class RedisClock
{
    private static readonly TimeSpan HangGuard = TimeSpan.FromSeconds(30);

    /// <summary>The longest pause that belongs to a publish: the channel's own, or one of the ingress between two of them.</summary>
    private static readonly TimeSpan LongestPause = TimeSpan.FromSeconds(2);

    /// <summary>
    /// Lets one pause after the other pass until the publish has ended, or <paramref name="atMost"/> is over. Returns how
    /// long that took on the clock.
    /// </summary>
    public static async Task<TimeSpan> RunToTheEndAsync(VirtualTimeProvider clock, Task publish, TimeSpan? atMost = null)
    {
        var started = clock.GetTimestamp();
        while (!(clock.GetElapsedTime(started) >= atMost) && await WaitForAPauseAsync(clock, publish) is { } endsAt)
            clock.AdvanceTo(endsAt);

        return clock.GetElapsedTime(started);
    }

    /// <summary>Returns when the publish has begun to wait, with the end of that pause; <c>null</c> when it has ended instead.</summary>
    public static async Task<DateTimeOffset?> WaitForAPauseAsync(VirtualTimeProvider clock, Task publish)
    {
        var deadline = DateTime.UtcNow + HangGuard;
        while (!publish.IsCompleted)
        {
            if (clock.NextTimerDueAt is { } due && due - clock.GetUtcNow() <= LongestPause)
                return due;

            if (DateTime.UtcNow > deadline)
                Assert.Fail("The publish neither ends nor waits.");
            await Task.Delay(5);
        }

        return null;
    }
}
