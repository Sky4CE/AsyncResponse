namespace AsyncResponse.Internal;

// Shared source for the SQL Server channel and flow store and for the EF Core flow store: each csproj pulls this file in via
// <Compile Include="..\..\Shared\SqlServerPrune.cs" />, so it compiles INTO each of them.

/// <summary>
/// The second way of a prune on SQL Server, for a batch that was refused over a lock on a page or on the whole table. READPAST
/// passes over locked rows, but not over those, and a batch is one statement: a single page that a report or an open
/// transaction keeps locked would keep everything from being deleted for as long as that lasts.
/// </summary>
internal static class SqlServerPrune
{
    /// <summary>The error of a statement that has waited for a lock longer than its LOCK_TIMEOUT.</summary>
    public const int LockRequestTimeout = 1222;

    /// <summary>The error of a read without locks from under which somebody has taken a page. The next one may come through.</summary>
    private const int ScanMoved = 601;

    /// <summary>
    /// Deletes the rows of one batch, apart from those behind such a lock. It lists them in the order of their keys, which is how
    /// they lie on the pages of a table that is clustered by its key, and deletes them piece by piece without waiting for
    /// anybody. A piece that meets a lock is halved until it is the one row that has to stay.
    /// <para>
    /// The list is read without locks, or it would run into the same one: the server may well read the table itself for it. It
    /// decides nothing, since each row is looked at again when it is deleted. The oldest come first, so that the index on the
    /// expiry is what the server reads for it on a large table.
    /// </para>
    /// <para>
    /// The answer is one number: how many rows it has deleted or, if some had to stay, -2 less that many. That not even the list
    /// was to be had counts as well. A parameter may not have the name of one of the variables.
    /// </para>
    /// </summary>
    /// <param name="table">The table, quoted.</param>
    /// <param name="keys">The columns of its key, quoted if need be.</param>
    /// <param name="expiry">The column with the time a row expires.</param>
    /// <param name="now">What that is compared with.</param>
    /// <param name="batch">How many rows a batch has at most.</param>
    public static string AroundLocksSql(string table, string[] keys, string expiry, string now, int batch)
    {
        var key = string.Join(", ", keys);
        var sameRow = string.Join(" AND ", keys.Select(static column => $"pruned.{column} = expired.{column}"));
        return
            $"""
            SET NOCOUNT ON;
            SET LOCK_TIMEOUT 500;
            DECLARE @deleted int = 0, @left int = 0, @count int = 0, @first int = 1, @size int = {batch / 2};
            BEGIN TRY
                SELECT {key}, ROW_NUMBER() OVER (ORDER BY {key}) AS asyncresponse_place INTO #expired
                FROM (SELECT TOP ({batch}) {key} FROM {table} WITH (READUNCOMMITTED) WHERE {expiry} <= {now} ORDER BY {expiry}) AS oldest;
                SET @count = @@ROWCOUNT;
                SET LOCK_TIMEOUT 0;
                WHILE @first <= @count
                BEGIN
                    BEGIN TRY
                        DELETE pruned
                        FROM #expired AS expired
                        INNER LOOP JOIN {table} AS pruned WITH (UPDLOCK, ROWLOCK, READPAST) ON {sameRow}
                        WHERE expired.asyncresponse_place >= @first AND expired.asyncresponse_place < @first + @size AND pruned.{expiry} <= {now};
                        SET @deleted += @@ROWCOUNT;
                        SET @first += @size;
                        SET @size *= 2;
                    END TRY
                    BEGIN CATCH
                        IF ERROR_NUMBER() <> {LockRequestTimeout} THROW;
                        IF @size > 1
                            SET @size /= 2;
                        ELSE
                        BEGIN
                            SET @left += 1;
                            SET @first += 1;
                        END;
                    END CATCH;
                END;
                SET LOCK_TIMEOUT -1;
                DROP TABLE #expired;
            END TRY
            BEGIN CATCH
                IF ERROR_NUMBER() NOT IN ({LockRequestTimeout}, {ScanMoved}) THROW;
                SET @left += 1;
            END CATCH;
            SET LOCK_TIMEOUT -1;
            SELECT CASE WHEN @left > 0 THEN -2 - @deleted ELSE @deleted END;
            """;
    }
}
