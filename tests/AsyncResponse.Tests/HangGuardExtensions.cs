using Xunit;

namespace AsyncResponse.Tests;

/// <summary>
/// A hang guard for calls that are to end with a <see cref="TimeoutException"/> of their own. <c>WaitAsync</c> throws the same
/// type when it gives up, so a call that never ends would pass for one that has timed out.
/// </summary>
internal static class HangGuardExtensions
{
    private static readonly TimeSpan HangGuard = TimeSpan.FromSeconds(30);

    /// <summary>Completes as the call does. Fails the test when that takes 30 seconds.</summary>
    public static async Task EndsAsync(this Task call)
    {
        using var ended = new CancellationTokenSource();
        if (await Task.WhenAny(call, Task.Delay(HangGuard, ended.Token)) != call)
            Assert.Fail($"The call did not end within {HangGuard.TotalSeconds:0} seconds.");
        await ended.CancelAsync();
        await call;
    }
}
