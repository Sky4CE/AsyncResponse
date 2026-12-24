namespace AsyncResponse;

/// <summary>
/// Thrown by <see cref="IRecoveryStateStore.GetAllAsync"/> when a correlation id has stored,
/// unexpired recovery registrations that this build cannot interpret: malformed JSON, an incomplete
/// identity, or a schema version outside <see cref="RecoveryStateSchema.IsReadable"/>. Stores whose
/// registrations share one blob per correlation id (Redis, NATS) also throw it from
/// <see cref="IRecoveryStateStore.SaveAsync"/> when the stored envelope itself is unparseable: a
/// rewrite that read "unreadable" as "missing" would commit just the new registration over
/// registrations it could not enumerate, destroying every armed callback the blob held.
/// <para>
/// It draws for the recovery path the distinction that <see cref="FlowStateUnreadableException"/>
/// draws for durable-flow ledgers. An empty registration list means "nobody ever armed a recovery
/// callback for this response", and the lost-subscriber dispatcher answers that by acknowledging
/// the delivery — correctly, because there is nothing to run. If unreadable registrations were
/// filtered out, the list would be empty as well: a terminal response would be acknowledged
/// although the callback that should receive it never runs, and it would cease to exist.
/// </para>
/// <para>
/// <b>One unreadable registration refuses the whole lookup</b>, readable siblings included, and the
/// lookup is refused before any callback runs. If the readable ones were returned alone, the
/// dispatcher would invoke and consume them and the transport would acknowledge the response, while
/// the unreadable registration stays armed with no payload left to deliver: then neither a build
/// that can read it nor a repair would recover anything. So no registration of the correlation id
/// is dispatched, and the delivery is retried or dead-lettered. A build that can read every
/// registration (the newer one a rolling upgrade is bringing up), or an operator who repairs or
/// removes the unreadable one, settles all of them from the retained payload. Nothing is invoked
/// twice, because the readable siblings have not been called.
/// </para>
/// <para>
/// On the database channels and NATS, a registration rejected because it carries another
/// correlation id (one that a case-insensitive collation matched) is readable and belongs
/// elsewhere; it counts as absent, not unreadable. Redis keys are exact, so there such an entry is
/// corrupt and counts as unreadable.
/// </para>
/// </summary>
public sealed class RecoveryStateUnreadableException : InvalidOperationException
{
    /// <summary>Creates the exception for <paramref name="correlationId"/>.</summary>
    public RecoveryStateUnreadableException(string? correlationId, int unreadableCount)
        : base(
            $"{unreadableCount} stored recovery registration(s) for correlation id '{correlationId}' are unreadable by " +
            "this build (malformed, incomplete identity, or an unsupported schema version). No registration of this " +
            "correlation id is dispatched — not even a readable one — and the response must not be acknowledged as " +
            "handled; the delivery is retried or dead-lettered so a build that can read them, or an operator, resolves it.")
    {
        CorrelationId = correlationId;
        UnreadableCount = unreadableCount;
    }

    /// <summary>The correlation id whose registrations could not be read.</summary>
    public string? CorrelationId { get; }

    /// <summary>How many stored registrations were rejected, for metrics and operator triage.</summary>
    public int UnreadableCount { get; }
}
