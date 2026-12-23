using AsyncResponse.Testing;
using System.Diagnostics;
using Xunit;

namespace AsyncResponse.Tests;

/// <summary>
/// Drives a background loop over a <see cref="VirtualTimeProvider"/>, one named timer at a time.
/// <para>
/// A loop arms its next timer in a continuation on the thread pool, and a busy machine runs that late.
/// A test that advances to whatever timer is there overtakes the loop: the timer it is after is then
/// armed behind the moved clock, too late for the window under test. So a step here first waits, in
/// real time, for the one timer it is about, and only then moves the clock.
/// </para>
/// </summary>
internal static class VirtualClockSteps
{
    /// <summary>The bound on a wait for something that must happen, never a timing under test.</summary>
    private static readonly TimeSpan HangGuard = TimeSpan.FromSeconds(30);

    /// <summary>Waits until the condition holds. When it never does, the test fails with <paramref name="otherwise"/>.</summary>
    public static Task UntilAsync(Func<bool> condition, string otherwise) => UntilAsync(condition, () => otherwise);

    /// <inheritdoc cref="UntilAsync(Func{bool}, string)"/>
    public static async Task UntilAsync(Func<bool> condition, Func<string> otherwise)
    {
        var waiting = Stopwatch.StartNew();
        while (!condition())
        {
            if (waiting.Elapsed > HangGuard)
                Assert.Fail(otherwise());

            await Task.Delay(10);
        }
    }

    /// <summary>Waits until the clock's next timer is the one due at <paramref name="due"/>, then moves the clock to it.</summary>
    public static Task AdvanceToTimerAsync(this VirtualTimeProvider clock, DateTimeOffset due, string otherwise)
        => clock.AdvanceToTimerAsync(due, due, otherwise);

    /// <summary>
    /// The same for a timer whose time is only known roughly, such as a backoff with jitter. No other
    /// timer may be due between <paramref name="earliest"/> and <paramref name="latest"/>.
    /// </summary>
    public static async Task AdvanceToTimerAsync(
        this VirtualTimeProvider clock,
        DateTimeOffset earliest,
        DateTimeOffset latest,
        string otherwise)
    {
        DateTimeOffset? next = null;
        await UntilAsync(
            () => (next = clock.NextTimerDueAt) >= earliest && next <= latest,
            () => $"{otherwise} (it is {clock.GetUtcNow():HH:mm:ss.fff}, the next timer is due {(next is { } due ? due.ToString("HH:mm:ss.fff") : "never")})");
        clock.AdvanceTo(next!.Value);
    }
}
