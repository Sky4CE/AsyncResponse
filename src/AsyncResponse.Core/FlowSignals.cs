namespace AsyncResponse;

/// <summary>
/// Tells whoever waits in this process for something to happen to a run that it has happened here. It only saves them time:
/// what happens in another process they find out by looking.
/// </summary>
internal abstract class FlowSignals
{
    // Also the lock for everything below.
    private readonly Dictionary<string, List<Watch>> _watches = new(StringComparer.Ordinal);
    private int _asleep;

    /// <summary>
    /// Deliveries asleep in <see cref="Watch.SleepAsync"/> — a wait on the engine clock, not user code
    /// (AsyncResponse.Testing's quiescence probe). One whose signal has come does not count any more.
    /// </summary>
    public int Asleep => Volatile.Read(ref _asleep);

    /// <summary>Watches for a signal about <paramref name="flowId"/>, until the result is disposed.</summary>
    public Watch WatchFor(string flowId)
    {
        var watch = new Watch(this, flowId);
        lock (_watches)
        {
            if (!_watches.TryGetValue(flowId, out var watches))
                _watches.Add(flowId, watches = []);
            watches.Add(watch);
        }

        return watch;
    }

    /// <summary>It has happened to <paramref name="flowId"/>, in this process.</summary>
    public void Announce(string flowId)
    {
        lock (_watches)
        {
            if (_watches.TryGetValue(flowId, out var watches))
                watches.ForEach(static watch => watch.Signal());
        }
    }

    internal sealed class Watch(FlowSignals owner, string flowId) : IDisposable
    {
        private TaskCompletionSource _signalled = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private bool _sleeps;

        /// <summary>Completes with the next signal; completed already when one has come since the last <see cref="Reset"/>.</summary>
        public Task Signalled
        {
            get
            {
                lock (owner._watches)
                    return _signalled.Task;
            }
        }

        /// <summary>
        /// To be called before looking whether it has happened: a signal after that ends the next wait at once.
        /// </summary>
        /// <returns>Whether a signal had come.</returns>
        public bool Reset()
        {
            lock (owner._watches)
            {
                if (!_signalled.Task.IsCompleted)
                    return false;

                _signalled = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                return true;
            }
        }

        /// <summary>Tells everybody who watches this run, this watch included.</summary>
        public void Announce() => owner.Announce(flowId);

        /// <summary>Completes with <paramref name="poll"/>, or once the signal has come.</summary>
        public async Task SleepAsync(Task poll)
        {
            Task signalled;
            lock (owner._watches)
            {
                signalled = _signalled.Task;
                if (!signalled.IsCompleted)
                {
                    _sleeps = true;
                    owner._asleep++;
                }
            }

            try
            {
                await (await Task.WhenAny(poll, signalled).ConfigureAwait(false)).ConfigureAwait(false);
            }
            finally
            {
                lock (owner._watches)
                    WakeUp();
            }
        }

        internal void Signal()
        {
            WakeUp();
            _signalled.TrySetResult();
        }

        private void WakeUp()
        {
            if (!_sleeps)
                return;

            _sleeps = false;
            owner._asleep--;
        }

        public void Dispose()
        {
            lock (owner._watches)
            {
                var watches = owner._watches[flowId];
                watches.Remove(this);
                if (watches.Count == 0)
                    owner._watches.Remove(flowId);
            }
        }
    }
}
