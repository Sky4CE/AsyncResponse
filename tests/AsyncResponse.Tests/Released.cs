namespace AsyncResponse.Tests;

/// <summary>Whether the garbage collector gets an object back.</summary>
internal static class Released
{
    /// <summary>
    /// Collects until the target of <paramref name="use"/> is gone, and says whether that has happened. What a cache holds
    /// stays, however long this goes on.
    /// <para>
    /// All of it runs on a stack of its own. xUnit goes on with a test on top of the stack on which the one before has ended,
    /// and what the compiled code keeps alive there (after an assertion about a collection, for one) holds every load context
    /// that is created meanwhile.
    /// </para>
    /// </summary>
    public static async Task<bool> EventuallyAsync(Func<WeakReference> use)
    {
        await Task.Yield();
        var target = use();
        var started = TimeProvider.System.GetTimestamp();
        while (true)
        {
            GC.Collect();
            GC.WaitForPendingFinalizers();
            if (!target.IsAlive)
                return true;
            if (TimeProvider.System.GetElapsedTime(started) > TimeSpan.FromSeconds(30))
                return false;

            await Task.Delay(20);
        }
    }
}
