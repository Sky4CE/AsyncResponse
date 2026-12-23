namespace AsyncResponse;

/// <summary>
/// A response channel that can tell, at host start, that the broker it was pointed at is set up in a way
/// it cannot work with. The startup validator asks each registered one, so that such a deployment stops
/// at its first host instead of losing responses once it runs.
/// <para>
/// The rule of <see cref="IFlowStateStoreStartupProbe"/> applies here too: only a REFUSAL may throw. An
/// implementation bounds its own I/O, and a broker that cannot be asked does not keep a host from starting.
/// </para>
/// </summary>
internal interface IResponseChannelStartupProbe
{
    /// <summary>Throws when the channel refuses the broker's configuration; returns otherwise.</summary>
    Task VerifyConfigurationAsync(CancellationToken cancellationToken);
}
