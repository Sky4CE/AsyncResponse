namespace AsyncResponse;

/// <summary>
/// Runs the <c>OnBackgroundFailure</c> reports a stopping early-ACK subscriber owes for the entries its
/// drain budget did not reach, within the reserve the stop kept for them.
/// </summary>
internal static class StopTimeReports
{
    /// <summary>
    /// How long the reports still to be started when the reserve ends may take to start. Reports that
    /// hand their work to a task are started in no time; only one that holds its thread uses this up.
    /// </summary>
    internal static readonly TimeSpan StartGrace = TimeSpan.FromSeconds(1);

    /// <summary>
    /// Runs <paramref name="reportAll"/>, which makes the reports one after the other and awaits each
    /// only while <paramref name="reserve"/> lasts, and waits for it until the reserve is over (plus
    /// <see cref="StartGrace"/> for the ones not started yet).
    /// <para>
    /// The callbacks are the application's code. Called on the stop path itself, one that works
    /// synchronously could not be bounded (three hundred reports of 50 ms each would hold a
    /// five-second reserve for fifteen), and one that blocks its thread would never let the stop
    /// return. All of them run on one thread-pool thread, so however many there are, a blocking
    /// callback holds one thread, not the pool the rest of the host needs for its own stop.
    /// </para>
    /// </summary>
    public static async Task RunAsync(Func<Task> reportAll, CancellationToken reserve)
    {
        var reporting = Task.Run(reportAll, CancellationToken.None);
        try
        {
            await reporting.WaitAsync(reserve).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (reserve.IsCancellationRequested)
        {
            if (await Task.WhenAny(reporting, Task.Delay(StartGrace, CancellationToken.None)).ConfigureAwait(false) == reporting)
                return;

            // Left running; whatever it ends with is the callback's own affair.
            _ = reporting.ContinueWith(
                static abandoned => _ = abandoned.Exception,
                CancellationToken.None,
                TaskContinuationOptions.OnlyOnFaulted | TaskContinuationOptions.ExecuteSynchronously,
                TaskScheduler.Default);
        }
    }
}
