namespace AsyncResponse.Transports.Redis;

/// <summary>
/// One entry that this process works on under ack-after-handler, and how many deliveries of it Redis counts.
/// <para>
/// Redis counts a delivery when it hands the entry out, and an entry that has been handed out too often is buried
/// without another run. That is meant for a job that ends its process, so a delivery counts only while the job's code
/// runs. While the job only waits, in a durable flow or for its first turn, the delivery is taken out of the count,
/// and it is back in before the code goes on. Otherwise one job that ends its process a few times would use up the
/// attempts of all the flows that wait beside it.
/// </para>
/// </summary>
/// <param name="_attempt">What Redis counted when it handed the entry out, this delivery included.</param>
/// <param name="_claim">
/// Starts the entry's idle clock afresh, and sets its count to the number given; <c>null</c> leaves the count alone.
/// </param>
/// <param name="_clock">The subscriber's clock.</param>
internal sealed class RedisEntryInHand(int _attempt, Func<int?, CancellationToken, Task> _claim, TimeProvider _clock)
{
    /// <summary>How long a job may wait before its delivery is taken out: most waits are over by then, and cost no command.</summary>
    internal static readonly TimeSpan ShortWait = TimeSpan.FromSeconds(1);

    /// <summary>
    /// How long the count may hold up a job that is about to go on. Without an answer from Redis it goes on all the
    /// same, and the next refresh corrects the count.
    /// </summary>
    internal static readonly TimeSpan CorrectionLimit = TimeSpan.FromSeconds(3);

    // Where the count can stand, seen from the one Redis handed the entry out with.
    private const int Counts = 0;
    private const int TakenOut = -1;
    private const int Unknown = 1;

    // One command at a time. A refresh that is still on its way with the lower count would undo the correction.
    private readonly SemaphoreSlim _oneAtATime = new(1, 1);

    // The last wait of the job: when it began, and the news of it.
    private long _waitingSince;
    private TaskCompletionSource _waitHasBegun = NewSignal();

    // The place of the job, once its turn has come.
    private DeliverySlot? _slot;
    private volatile bool _waitsForItsTurn;

    // Both change only while _oneAtATime is held.
    private volatile int _count;
    private volatile bool _isGivenBack;

    /// <summary>Whether Redis has another count than the one for what the job does right now.</summary>
    public bool NeedsCorrection => _count != WhatTheJobAsksFor;

    private int WhatTheJobAsksFor => (Volatile.Read(ref _slot)?.OnlyWaits ?? _waitsForItsTurn) ? TakenOut : Counts;

    /// <summary>The job cannot start yet.</summary>
    public void WaitsForItsTurn()
    {
        _waitsForItsTurn = true;
        BeginsToWait();
    }

    // Only passes the news on, because it is called on the job's own thread.
    private void BeginsToWait()
    {
        Interlocked.Exchange(ref _waitingSince, _clock.GetTimestamp());
        Volatile.Read(ref _waitHasBegun).TrySetResult();
    }

    /// <summary>The job's turn has come. Completes once its delivery counts.</summary>
    public Task StartsAsync(DeliverySlot slot)
    {
        slot.BeginsToWait = BeginsToWait;
        slot.BeforeGoingOn = CorrectAsync;
        Volatile.Write(ref _slot, slot);
        return CorrectAsync();
    }

    /// <summary>
    /// Waits until the next refresh is due: for <paramref name="wait"/>, or until the job has been waiting for
    /// <see cref="ShortWait"/> and its delivery still counts.
    /// </summary>
    public async Task UntilDueAsync(TimeSpan wait, CancellationToken released)
    {
        var from = _clock.GetTimestamp();
        while (wait - _clock.GetElapsedTime(from) is { Ticks: > 0 } left)
        {
            var waitHasBegun = Volatile.Read(ref _waitHasBegun).Task;
            var due = Task.Delay(left, _clock, released);
            if (await Task.WhenAny(due, waitHasBegun).ConfigureAwait(false) == due)
            {
                await due.ConfigureAwait(false); // throws once the entry is let go of
                return;
            }

            // First the new signal, then the time: a wait that begins meanwhile is in one of the two.
            Interlocked.Exchange(ref _waitHasBegun, NewSignal());
            if (ShortWait - Waiting() is { Ticks: > 0 } rest)
                await Task.Delay(left < rest ? left : rest, _clock, released).ConfigureAwait(false);
            if (NeedsCorrection && Waiting() >= ShortWait)
                return;
        }

        TimeSpan Waiting() => _clock.GetElapsedTime(Interlocked.Read(ref _waitingSince));
    }

    /// <summary>Starts the entry's idle clock afresh, and corrects its count with the same command.</summary>
    public Task RefreshAsync(CancellationToken givenUp) => ClaimAsync(target: null, onlyToCorrect: false, givenUp);

    /// <summary>Brings the count in line with what the job does right now, where it is not. Limits itself, and never throws.</summary>
    public Task CorrectAsync() => CorrectAsync(target: null);

    /// <summary>
    /// For the end of a delivery that leaves the entry pending: whether it <paramref name="counts"/> as an attempt.
    /// Limits itself, and never throws.
    /// </summary>
    public Task EndsAsync(bool counts) => CorrectAsync(counts ? Counts : TakenOut);

    /// <summary>
    /// For an entry that goes back to the queue because its job will not run here. <paramref name="giveBack"/> gets the count
    /// without this delivery, and sends the last command for the entry: a correction behind it would take the entry back.
    /// </summary>
    public async Task GoesBackAsync(Func<int, Task> giveBack, CancellationToken givenUp)
    {
        await _oneAtATime.WaitAsync(givenUp).ConfigureAwait(false);
        try
        {
            _isGivenBack = true;
            await giveBack(_attempt - 1).ConfigureAwait(false);
        }
        finally
        {
            _oneAtATime.Release();
        }
    }

    private Task CorrectAsync(int? target)
    {
        // The usual case, after a short wait too: nothing is on its way, and nothing to correct.
        if (_oneAtATime.Wait(0))
        {
            var correct = _isGivenBack || _count == (target ?? WhatTheJobAsksFor);
            _oneAtATime.Release();
            if (correct)
                return Task.CompletedTask;
        }

        return CorrectWithinLimitAsync(target);
    }

    private async Task CorrectWithinLimitAsync(int? target)
    {
        try
        {
            await BoundedCall.RunAsync(
                givenUp => ClaimAsync(target, onlyToCorrect: true, givenUp),
                CorrectionLimit,
                "Correcting the delivery count of a Redis entry",
                CancellationToken.None,
                _clock).ConfigureAwait(false);
        }
        catch (Exception)
        {
            // Redis is away, which the heartbeat reports. Its next refresh corrects the count as well.
        }
    }

    private async Task ClaimAsync(int? target, bool onlyToCorrect, CancellationToken givenUp)
    {
        await _oneAtATime.WaitAsync(givenUp).ConfigureAwait(false);
        try
        {
            var count = target ?? WhatTheJobAsksFor;
            var isCorrect = _count == count;
            if (_isGivenBack || (isCorrect && onlyToCorrect))
                return;

            // Unknown until the command has got through: one that fails may have taken effect all the same.
            if (!isCorrect)
                _count = Unknown;
            await _claim(isCorrect && count == Counts ? null : _attempt + count, givenUp).ConfigureAwait(false);
            _count = count;
        }
        finally
        {
            _oneAtATime.Release();
        }
    }

    private static TaskCompletionSource NewSignal() => new(TaskCreationOptions.RunContinuationsAsynchronously);
}
