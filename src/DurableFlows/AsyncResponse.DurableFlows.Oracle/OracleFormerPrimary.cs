using Oracle.ManagedDataAccess.Client;

namespace AsyncResponse.DurableFlows.Oracle;

/// <summary>
/// The way out after a failover behind an address that moves with the primary (a Data Guard service, a DNS name).
/// Connections that lead to a standby are refused every write and answered every read, so the pool takes them for good
/// and hands them out again. Emptying the pool sends the next connection where the address leads by then.
/// <para>
/// Every operation of the store goes through <see cref="LeaveOn"/>. Whoever acts on "there is none" asks for the
/// server's <see cref="RoleSql"/> first.
/// </para>
/// </summary>
/// <param name="connectionString">Exactly as it is opened: it names the pool.</param>
internal sealed class OracleFormerPrimary(string connectionString)
{
    /// <summary>
    /// How often the pool may be emptied. It may be the application's own, and until the address has moved
    /// the new connections lead to the same server.
    /// </summary>
    internal static readonly TimeSpan PoolClearInterval = TimeSpan.FromSeconds(10);

    /// <summary>An expression: what the database is, <c>PRIMARY</c> or one of the kinds of standby.</summary>
    public const string RoleSql = "SYS_CONTEXT('USERENV', 'DATABASE_ROLE')";

    /// <summary>A condition: whether the database is a standby that takes no writes. A snapshot standby takes them; it is there to rehearse on.</summary>
    public const string IsStandbySql = RoleSql + " IN ('PHYSICAL STANDBY', 'LOGICAL STANDBY')";

    /// <summary>ORA-16000: a write to a database that is open for read-only access. ORA-16224: one that a logical standby guards.</summary>
    private const int OpenReadOnly = 16000, Guarded = 16224;

    private readonly Throttle _clears = new(PoolClearInterval);

    /// <summary>Whether a server that has answered <see cref="RoleSql"/> with this is a standby that takes no writes. One that has nothing to say is not.</summary>
    public static bool IsStandby(string? role) => role?.ToUpperInvariant() is "PHYSICAL STANDBY" or "LOGICAL STANDBY";

    /// <summary>
    /// Empties the pool when <paramref name="exception"/> is a write refused as read-only. Always
    /// <c>false</c>, for an exception filter that passes everything on: <c>catch (Exception ex) when (formerPrimary.LeaveOn(ex)) { throw; }</c>.
    /// </summary>
    public bool LeaveOn(Exception exception)
    {
        if (exception is OracleException refused && refused.Errors.Cast<OracleError>().Any(static error => error.Number is OpenReadOnly or Guarded))
            Leave();
        return false;
    }

    /// <summary>
    /// What to throw instead of answering "no" (see <see cref="ReadOnlyServerException"/>); empties the pool as well.
    /// </summary>
    /// <param name="question">What was asked, to begin a sentence: "The lease of durable flow 'x'".</param>
    public ReadOnlyServerException Refuse(string question)
    {
        Leave();
        return new ReadOnlyServerException(question, "Oracle");
    }

    private void Leave()
    {
        if (!_clears.TryPass())
            return;

        try
        {
            using var connection = new OracleConnection(connectionString); // Names the pool; it is never opened.
            OracleConnection.ClearPool(connection);
        }
        catch (InvalidOperationException)
        {
            // There is no pool of that name (Pooling=false).
        }
    }
}
