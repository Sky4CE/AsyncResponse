using AsyncResponse;

namespace ColdStartContracts;

/// <summary>
/// The payload of the cold-start recovery test. Only the signature of that test's callback service
/// may mention it: any code that uses it when it runs loads this assembly, and the test then proves
/// nothing (it checks, and says so).
/// </summary>
public sealed class ColdStartResult : IAsyncResponsePayload
{
    /// <summary>What the late response reports.</summary>
    public string? OrderId { get; set; }

    /// <inheritdoc />
    public RecoveryAction OnRecovery() => OrderId is null ? RecoveryAction.Fail : RecoveryAction.Resume;
}
