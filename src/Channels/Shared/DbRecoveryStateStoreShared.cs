using Microsoft.Extensions.Logging;
using System.Runtime.CompilerServices;
using System.Text.Json;
using System.Text.Json.Serialization.Metadata;

namespace AsyncResponse.Channels;

// Shared source for the database-backed channels' recovery-state stores (PostgreSQL, SQL Server,
// MongoDB), compiled INTO each provider assembly via <Compile Include> exactly like DbChannelShared.cs,
// and bound to the provider's store through the same DbChannelStore global using alias. The behaviour
// (validation, JsonSafety, the unreadable-row rules) must be the same for all three, so it is written
// once. Each provider keeps a thin sealed derivation: the DI registrations, the ILogger<T> categories
// and the test projects (through InternalsVisibleTo) name the provider's own type.

/// <summary>
/// Provider-agnostic <see cref="IRecoveryStateStore"/> and <see cref="IRecoveryStateScanner"/> over
/// a database channel store: argument validation, and materialization of the stored registrations
/// with the unreadable-row rules.
/// </summary>
internal abstract class DbRecoveryStateStoreBase(
    DbChannelStore store,
    ILogger logger,
    string providerName) : IRecoveryStateStore, IRecoveryStateScanner
{
    /// <inheritdoc />
    public async Task SaveAsync(string correlationId, RecoveryState state, TimeSpan ttl, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(correlationId);
        ArgumentNullException.ThrowIfNull(state);
        if (ttl <= TimeSpan.Zero)
            throw new ArgumentOutOfRangeException(nameof(ttl), "TTL must be greater than zero.");
        if (!string.Equals(state.CorrelationId, correlationId, StringComparison.Ordinal))
            throw new ArgumentException("The recovery-state correlation id must match the store key.", nameof(state));
        if (state.SchemaVersion != RecoveryStateSchema.Current)
            throw new ArgumentException("The recovery state must use the current schema version.", nameof(state));

        cancellationToken.ThrowIfCancellationRequested();
        if (state.RegistrationId == Guid.Empty)
            state.RegistrationId = Guid.NewGuid();

        await store.SaveRecoveryStateAsync(correlationId, state, ttl, cancellationToken).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async Task<IReadOnlyList<RecoveryState>> GetAllAsync(string correlationId, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(correlationId);
        cancellationToken.ThrowIfCancellationRequested();

        IReadOnlyList<string> jsonStates;
        try
        {
            jsonStates = await store.LoadRecoveryStatesAsync(correlationId, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex) when (DbChannelStore.IsTransient(ex) && ChannelOutage.Mark(ex))
        {
            // The filter only marks (see ChannelOutage). A publish that finds no live waiter looks
            // here for one to recover: answered with the database's error, the ingress would run the
            // failure callback for a response the worker produced successfully. MongoDB refuses such
            // a lookup with RecoveryStateUnconfirmedException, which has the same effect.
            throw;
        }

        return DeserializeStates(jsonStates, correlationId);
    }

    /// <inheritdoc />
    public Task<bool> TryDeleteAsync(string correlationId, Guid registrationId, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(correlationId);
        if (registrationId == Guid.Empty)
            throw new ArgumentException("Registration id cannot be empty.", nameof(registrationId));
        cancellationToken.ThrowIfCancellationRequested();
        return store.DeleteRecoveryStateAsync(correlationId, registrationId, cancellationToken);
    }

    /// <inheritdoc />
    public async IAsyncEnumerable<RecoveryState> ScanAsync([EnumeratorCancellation] CancellationToken cancellationToken = default)
    {
        // Unreadable rows are counted, and reported once the readable ones have all been yielded (see
        // RecoveryStateScanUnreadableException). Dropped silently, they would leave the scan complete
        // over the readable subset, and the recovery health check would read Healthy although those
        // registrations cannot be recovered.
        var unreadable = 0;
        using var log = new RecoveryScanLog(logger);
        await foreach (var json in store.ScanRecoveryStateJsonAsync(cancellationToken).ConfigureAwait(false))
        {
            var state = ReadState(json, correlationId: null, log, ref unreadable);
            if (state is not null)
                yield return state;
        }

        if (unreadable > 0)
            throw new RecoveryStateScanUnreadableException(unreadable);
    }

    private IReadOnlyList<RecoveryState> DeserializeStates(IReadOnlyList<string> jsonStates, string correlationId)
    {
        if (jsonStates.Count == 0)
            return [];

        var states = new List<RecoveryState>(jsonStates.Count);
        var unreadable = 0;
        foreach (var json in jsonStates)
        {
            var state = DeserializeState(json, correlationId, ref unreadable);
            if (state is not null)
                states.Add(state);
        }

        // A row this build cannot interpret is a registration whose callback cannot run, not an absent
        // one. If the readable rest were returned — or, with none, an empty list ("no recovery callback
        // was ever armed") — the dispatcher would consume the response and the transport acknowledge
        // it, while the unreadable registration stays armed with no payload left to deliver: a build
        // that can read it, or a repaired row, would then recover nothing. The whole lookup is refused
        // instead, before any callback runs (so no readable sibling is invoked twice), and redelivery
        // or dead-lettering keeps the payload for a build or an operator that can resolve it (see
        // RecoveryStateUnreadableException).
        //
        // Only rows this build could not INTERPRET count. A row rejected for belonging to another
        // correlation id is perfectly readable: a case-insensitive collation matched the wrong key, and
        // refusing it is the ordinal re-check doing its job. For the id actually asked about, that is
        // absence, not corruption, and absence must stay an empty list.
        if (unreadable > 0)
            throw new RecoveryStateUnreadableException(correlationId, unreadable);

        return states;
    }

    /// <summary>The registration's metadata off the library's resolver; property names match case-sensitively.</summary>
    private static readonly JsonTypeInfo<RecoveryState> _stateTypeInfo =
        AsyncResponseJson.GetTypeInfo<RecoveryState>(AsyncResponseJson.Default);

    // private protected, not private: the provider test suites reach it by reflection through the
    // derived store types, and reflection over a derived type sees inherited non-private members only.
    private protected RecoveryState? DeserializeState(string json, string? correlationId, ref int unreadable)
        => ReadState(json, correlationId, logger, ref unreadable);

    /// <summary>
    /// The registration in <paramref name="json"/>, or <c>null</c> for one that is refused. <paramref name="correlationId"/>
    /// is the id that was asked for, and <c>null</c> in a scan, whose <paramref name="log"/> makes one line of all it refuses.
    /// </summary>
    private RecoveryState? ReadState(string json, string? correlationId, ILogger log, ref int unreadable)
    {
        // Every warning below goes through SafeLog: Microsoft.Extensions.Logging rethrows a provider's
        // failure, and a throwing logger would put its own exception in place of this method's
        // documented outcomes — the ordinal re-check's "absent", the unreadable count that becomes
        // RecoveryStateUnreadableException / RecoveryStateScanUnreadableException. A lost-subscriber
        // publish for the id would fail (and be redelivered) over a log line, and the watchdog's scan
        // would end with an unrelated error.
        //
        // An id that comes out of the stored JSON is quoted escaped and cut (Quoted): whoever can write to the
        // store chooses it.
        try
        {
            // Through JsonSafety, not the raw reader: the exception logged below is the body-free
            // rebuild (size and position). The reader's own appends `Path: $.Context['<key>']` built
            // from the stored registration's context keys — tenant and auth baggage — which the warning
            // would carry into the application log.
            var state = JsonSafety.SafeDeserialize(json, _stateTypeInfo);
            if (state is null)
            {
                unreadable++;
                return null;
            }

            if (state.RegistrationId == Guid.Empty || string.IsNullOrWhiteSpace(state.CorrelationId))
            {
                SafeLog.Try(
                    (Logger: log, Provider: providerName, CorrelationId: Quoted(correlationId ?? state.CorrelationId)),
                    static s => s.Logger.LogWarning(
                        "{Provider} recovery state for correlationId {CorrelationId} has an incomplete identity; rejecting it.",
                        s.Provider,
                        s.CorrelationId));
                unreadable++;
                return null;
            }

            if (!RecoveryStateSchema.IsReadable(state.SchemaVersion))
            {
                SafeLog.Try(
                    (Logger: log, Provider: providerName, CorrelationId: Quoted(correlationId ?? state.CorrelationId), state.SchemaVersion),
                    static s => s.Logger.LogWarning(
                        "{Provider} recovery state for correlationId {CorrelationId} has unsupported schema version {SchemaVersion} (current: {Current}); rejecting it instead of risking a misinterpreted recovery.",
                        s.Provider,
                        s.CorrelationId,
                        s.SchemaVersion,
                        RecoveryStateSchema.Current));
                unreadable++;
                return null;
            }

            if (!string.IsNullOrWhiteSpace(correlationId)
                && !string.Equals(state.CorrelationId, correlationId, StringComparison.Ordinal))
            {
                SafeLog.Try(
                    (Logger: log, Provider: providerName, Stored: Quoted(state.CorrelationId), Expected: correlationId),
                    static s => s.Logger.LogWarning(
                        "{Provider} recovery state has correlationId {StoredCorrelationId}, expected {CorrelationId}; rejecting it.",
                        s.Provider, s.Stored, s.Expected));
                return null;
            }

            return state;
        }
        catch (Exception ex) when (ex is JsonException or InvalidDataException)
        {
            SafeLog.Try(
                (Logger: log, Error: ex, Provider: providerName, CorrelationId: correlationId),
                static s => s.Logger.LogWarning(s.Error, "Unreadable {Provider} recovery state for correlationId {CorrelationId}; skipping.", s.Provider, s.CorrelationId));
            unreadable++;
            return null;
        }
    }

    private static string? Quoted(string? correlationId)
        => correlationId is null ? null : DiagnosticText.EscapedExcerpt(correlationId, AsyncResponseChannelOptions.MaxCorrelationIdLength);
}
