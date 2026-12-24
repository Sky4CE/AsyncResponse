namespace AsyncResponse;

/// <summary>
/// For a worker transport with a ceiling on deliveries in flight (<see cref="IWorkerTransportInFlightLimit"/>) that
/// replaces the delivery of a durable flow which waits for longer, before the broker takes it back. A wait may outlast
/// the ceiling there.
/// </summary>
internal interface ILooksAfterWaitingFlows
{
    /// <summary>Whether it does so with its present options.</summary>
    bool LooksAfterWaitingFlows { get; }
}
