using System.Buffers;
using System.Data;
using System.Runtime.ExceptionServices;
using System.Text;
using Microsoft.Data.SqlClient;

namespace AsyncResponse.Internal;

// Shared source for the SQL Server channel, transport and flow store, which read texts of any size: each csproj pulls this
// file in via <Compile Include="..\..\Shared\SqlServerLargeText.cs" />, so it compiles INTO each of them.

/// <summary>
/// Reads a large text from a row as a stream. Asked for the value at once by an asynchronous read, SqlClient starts over
/// with every packet of the row that arrives, and the time grows with the square of the text's size.
/// </summary>
internal static class SqlServerLargeText
{
    /// <summary>
    /// How to open the reader for <see cref="ReadAsync"/>. The columns then have to be read in their order, the large one
    /// last if it can be. Not in sequence where columns are decrypted by the client (Always Encrypted): SqlClient does that
    /// only for a reader that takes the column as a whole, and throws for one that streams it.
    /// </summary>
    public static CommandBehavior BehaviorFor(string connectionString)
        => new SqlConnectionStringBuilder(connectionString).ColumnEncryptionSetting == SqlConnectionColumnEncryptionSetting.Enabled
            ? CommandBehavior.Default
            : CommandBehavior.SequentialAccess;

    /// <summary>Reads the text in column <paramref name="ordinal"/> of the current row, which must not be null.</summary>
    /// <param name="reader">The reader, on the row.</param>
    /// <param name="ordinal">The column.</param>
    /// <param name="command">The command behind the reader; cancelled when the token trips.</param>
    /// <param name="cancellationToken">Ends the read.</param>
    public static async Task<string> ReadAsync(SqlDataReader reader, int ordinal, SqlCommand command, CancellationToken cancellationToken)
    {
        // The stream does not take the token. What the client does for a value it reads as a whole, and as quietly.
        await using var stop = cancellationToken.UnsafeRegister(
            static state =>
            {
                try
                {
                    ((SqlCommand)state!).Cancel();
                }
                catch (Exception)
                {
                    // The command has ended meanwhile, or its connection has.
                }
            },
            command);
        using var text = reader.GetTextReader(ordinal);
        var whole = new StringBuilder();
        var buffer = ArrayPool<char>.Shared.Rent(8 * 1024);
        try
        {
            int read;
            while ((read = await text.ReadAsync(buffer, 0, buffer.Length).ConfigureAwait(false)) > 0)
                whole.Append(buffer, 0, read);
        }
        catch (IOException ex) when (ex.InnerException is SqlException failure)
        {
            // Without the stream's wrapping, as every other statement fails.
            ExceptionDispatchInfo.Throw(failure);
        }
        finally
        {
            ArrayPool<char>.Shared.Return(buffer);
        }

        cancellationToken.ThrowIfCancellationRequested();
        return whole.ToString();
    }
}
