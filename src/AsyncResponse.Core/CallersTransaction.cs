using System.Transactions;

namespace AsyncResponse;

/// <summary>
/// The ambient <see cref="Transaction"/> a flow is started in.
/// <para>
/// The start job may join it (the clients of PostgreSQL, SQL Server and Azure Service Bus enlist), so whether the
/// flow exists is for that transaction to decide. Everything else a start does stays out of it: the ledger is
/// written by the worker that gets the job, and a failure inside the transaction is the caller's to repeat,
/// together with the caller's own work. A database may have rolled all of that back by then, and a second
/// attempt from here would commit the job alone.
/// </para>
/// </summary>
internal readonly struct CallersTransaction
{
    // Null with Exists set: there is one, but it cannot be reached (see Current).
    private readonly Transaction? _transaction;

    private CallersTransaction(bool exists, Transaction? transaction)
    {
        Exists = exists;
        _transaction = transaction;
    }

    /// <summary>Whether the caller has one.</summary>
    public bool Exists { get; }

    /// <summary>
    /// The transaction ambient right now. Read it before the first <c>await</c>: a
    /// <see cref="TransactionScope"/> without async flow is current on the thread that created it only.
    /// </summary>
    public static CallersTransaction Current
    {
        get
        {
            try
            {
                var transaction = Transaction.Current;
                return new CallersTransaction(transaction is not null, transaction);
            }
            catch (InvalidOperationException)
            {
                // The caller's scope is complete but not disposed yet, and reading Current throws. It is
                // still the caller's scope.
                return new CallersTransaction(exists: true, transaction: null);
            }
        }
    }

    /// <summary>Runs <paramref name="work"/> outside the transaction, for all of its asynchronous flow.</summary>
    public Task RunOutsideAsync(Func<Task> work)
    {
        return _transaction is null ? work() : SuppressedAsync(work);

        static async Task SuppressedAsync(Func<Task> work)
        {
            using var scope = new TransactionScope(TransactionScopeOption.Suppress, TransactionScopeAsyncFlowOption.Enabled);
            await work().ConfigureAwait(false);
            scope.Complete();
        }
    }

    /// <summary>
    /// Runs <paramref name="work"/> inside the transaction, also when an <c>await</c> has meanwhile left the
    /// thread it was ambient on.
    /// </summary>
    public Task RunInsideAsync(Func<Task> work)
    {
        return _transaction is not { } transaction || Current._transaction == transaction
            ? work()
            : EnteredAsync(transaction, work);

        static async Task EnteredAsync(Transaction transaction, Func<Task> work)
        {
            using var scope = new TransactionScope(transaction, TransactionScopeAsyncFlowOption.Enabled);
            try
            {
                await work().ConfigureAwait(false);
            }
            finally
            {
                // Also after a failure: a scope left incomplete would roll the caller's transaction back.
                scope.Complete();
            }
        }
    }
}
