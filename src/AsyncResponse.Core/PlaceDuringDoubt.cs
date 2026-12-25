namespace AsyncResponse;

/// <summary>
/// The place that the delivery of a response has among its subscriber's <see cref="DeliverySlots"/>, while a channel cannot tell
/// yet whether anybody waits for the response (for a while after an outage). It goes to the next response meanwhile: with one
/// like that in every place, the answers that somebody does wait for would stand behind them. A recovery callback runs in a
/// place again. The wait for that has no limit, so whoever takes one back has to look once more whether nobody waits.
/// <para>
/// Only for what the ingress publishes itself. A job or a recovery callback that publishes keeps its place, because its own
/// code may be at work beside the publish.
/// </para>
/// </summary>
internal sealed class PlaceDuringDoubt : IAsyncDisposable
{
    private readonly DeliverySlot? _place = WorkerJobScope.Current is null && RecoveryCallbackScope.Current is null ? DeliverySlot.Current : null;
    private bool _isGivenAway;

    /// <summary>To be called before each pause between two looks.</summary>
    public void GiveAway()
    {
        if (_place is null || _isGivenAway)
            return;

        _isGivenAway = true;
        _place.Leave();
    }

    /// <summary>
    /// Waits for a place, if this one has been given away. Returns whether it had been: what was found out before that may be
    /// out of date.
    /// </summary>
    public async ValueTask<bool> TakeBackAsync()
    {
        if (!_isGivenAway)
            return false;

        await _place!.ReturnAsync(CancellationToken.None).ConfigureAwait(false);
        _isGivenAway = false;
        return true;
    }

    /// <inheritdoc />
    public async ValueTask DisposeAsync() => await TakeBackAsync().ConfigureAwait(false);
}
