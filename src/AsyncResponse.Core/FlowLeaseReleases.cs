namespace AsyncResponse;

/// <summary>
/// Tells the wake-ups of a run that wait in this process for its lease when an execution in this process has given that
/// lease back. A run that hands itself over publishes its next wake-up first and gives its lease back afterwards, so the
/// wake-up can be here before the lease is free. Without the signal it would sleep for a whole poll, and for ever on a
/// virtual clock that nobody moves.
/// </summary>
internal sealed class FlowLeaseReleases
{
    // Also the lock for everything below.
    private readonly Dictionary<string, List<Watch>> _watches = new(StringComparer.Ordinal);
    private int _asleep;

    /// <summary>
    /// Deliveries asleep in <see cref="Watch.SleepAsync"/> — a wait on the engine clock, not user code
    /// (AsyncResponse.Testing's quiescence probe). One whose signal has come does not count any more.
    /// </summary>
    public int Asleep => Volatile.Read(ref _asleep);

    /// <summary>Watches for a release of the lease of <paramref name="flowId"/>, until the result is disposed.</summary>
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

    /// <summary>An execution in this process has given back the lease of <paramref name="flowId"/>.</summary>
    public void Announce(string flowId)
    {
        lock (_watches)
        {
            if (_watches.TryGetValue(flowId, out var watches))
                watches.ForEach(static watch => watch.Release());
        }
    }

    internal sealed class Watch(FlowLeaseReleases owner, string flowId) : IDisposable
    {
        private TaskCompletionSource _released = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private bool _sleeps;

        /// <summary>To be called before the lease is asked for: a release after that ends the next sleep at once.</summary>
        public void Reset()
        {
            lock (owner._watches)
            {
                if (_released.Task.IsCompleted)
                    _released = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            }
        }

        /// <summary>Completes with <paramref name="poll"/>, or once the lease has been released.</summary>
        public async Task SleepAsync(Task poll)
        {
            Task released;
            lock (owner._watches)
            {
                released = _released.Task;
                if (!released.IsCompleted)
                {
                    _sleeps = true;
                    owner._asleep++;
                }
            }

            try
            {
                await (await Task.WhenAny(poll, released).ConfigureAwait(false)).ConfigureAwait(false);
            }
            finally
            {
                lock (owner._watches)
                    WakeUp();
            }
        }

        internal void Release()
        {
            WakeUp();
            _released.TrySetResult();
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
