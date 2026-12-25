using System.Runtime.CompilerServices;

namespace AsyncResponse;

/// <summary>
/// Marks the failure that a waiter is told of instead of a response over <see cref="AsyncResponseOptions.MaxInboundMessageChars"/>.
/// The remote system has done the work, and would answer the next request the same way. So a durable run ends over it, as over a
/// response that its ledger can never store, and does not send the request again.
/// <para>
/// A channel hands on nothing but the message of a failure, so the envelope carries the mark across
/// (<see cref="AsyncResponseEnvelope{T}.IsOversized"/>). It stands beside the exception, not in a type of its own: any other
/// waiter gets the exception that every failure from elsewhere comes as.
/// </para>
/// </summary>
internal static class OversizedResponse
{
    private static readonly ConditionalWeakTable<Exception, object> _marked = new();
    private static readonly object _mark = new();

    /// <summary>Marks <paramref name="failure"/>, and returns it.</summary>
    public static TException Mark<TException>(TException failure)
        where TException : Exception
    {
        _marked.AddOrUpdate(failure, _mark);
        return failure;
    }

    /// <summary>Whether <paramref name="failure"/> carries the mark.</summary>
    public static bool IsMarked(Exception failure) => _marked.TryGetValue(failure, out _);

    /// <summary>What the waiter gets for an <paramref name="envelope"/> that reports a failure.</summary>
    public static Exception ReadFailure<T>(AsyncResponseEnvelope<T> envelope)
    {
        var failure = new Exception(envelope.ExceptionMessage ?? "Unknown error during asynchronous processing.");
        return envelope.IsOversized ? Mark(failure) : failure;
    }
}
