using AsyncResponse.Channels.MongoDB;
using AsyncResponse.Channels.PostgreSQL;
using AsyncResponse.Channels.SqlServer;
using Microsoft.Extensions.Options;
using MongoDB.Driver;
using Moq;
using Npgsql;
using System.Reflection;
using System.Text.Json;
using Xunit;

namespace AsyncResponse.Tests;

/// <summary>
/// The recovery stores of the PostgreSQL, SQL Server and MongoDB channels: what they log about a stored
/// registration that they refuse. Its correlation id comes out of the stored JSON, so whoever can write to the
/// store chooses it.
/// </summary>
public sealed class Round70DbChannelRecoveryStoreTests
{
    private const string Forged = "corr-1\r\n2026-12-24 23:59:59 [Critical] a forged line";

    /// <summary>
    /// Quoted without its line breaks and cut to the longest id there can be: a row must not be able to forge a
    /// log line, nor to fill the log with a megabyte on every scan.
    /// </summary>
    [Theory]
    [InlineData(typeof(PostgreSqlRecoveryStateStore), "another id")]
    [InlineData(typeof(PostgreSqlRecoveryStateStore), "no registration id")]
    [InlineData(typeof(PostgreSqlRecoveryStateStore), "another schema version")]
    [InlineData(typeof(SqlServerRecoveryStateStore), "another id")]
    [InlineData(typeof(SqlServerRecoveryStateStore), "no registration id")]
    [InlineData(typeof(SqlServerRecoveryStateStore), "another schema version")]
    [InlineData(typeof(MongoDbRecoveryStateStore), "another id")]
    [InlineData(typeof(MongoDbRecoveryStateStore), "no registration id")]
    [InlineData(typeof(MongoDbRecoveryStateStore), "another schema version")]
    public void AStoredCorrelationId_IsQuotedOnOneLineAndCut(Type storeType, string refusedFor)
    {
        var logger = new CollectingLogger();
        var stored = new RecoveryState
        {
            RegistrationId = refusedFor == "no registration id" ? Guid.Empty : Guid.NewGuid(),
            CorrelationId = Forged + new string('x', 100_000),
            SchemaVersion = refusedFor == "another schema version" ? 99 : RecoveryStateSchema.Current
        };

        // A lookup names the id it asks for; the watchdog's scan names none, and what the row says is all there is.
        var read = Read(storeType, logger, JsonSerializer.Serialize(stored), correlationId: refusedFor == "another id" ? "corr-1" : null);

        Assert.Null(read);
        var line = Assert.Single(logger.Messages);
        Assert.DoesNotContain('\n', line);
        Assert.DoesNotContain('\r', line);
        Assert.Contains("corr-1\\u000d\\u000a", line, StringComparison.Ordinal);
        Assert.True(line.Length < 2_000, $"The line has {line.Length} characters.");
    }

    private static object? Read(Type storeType, CollectingLogger logger, string json, string? correlationId)
    {
        object store;
        if (storeType == typeof(PostgreSqlRecoveryStateStore))
        {
            var dataSource = NpgsqlDataSource.Create("Host=unused;Username=unused;Password=unused"); // Never connects.
            store = new PostgreSqlRecoveryStateStore(
                new PostgreSqlChannelSql(dataSource, Options.Create(new PostgreSqlAsyncResponseChannelOptions())),
                logger.For<PostgreSqlRecoveryStateStore>());
        }
        else if (storeType == typeof(SqlServerRecoveryStateStore))
        {
            store = new SqlServerRecoveryStateStore(
                new SqlServerChannelSql(Options.Create(new SqlServerAsyncResponseChannelOptions { ConnectionString = "Server=unused" })),
                logger.For<SqlServerRecoveryStateStore>());
        }
        else
        {
            var database = new Mock<IMongoDatabase>(MockBehavior.Loose).WithCounters();
            database.WithLooseCollection<MongoRecoveryStateDocument>();
            database.WithLooseCollection<MongoChannelMessageDocument>();
            database.WithLooseCollection<MongoChannelSubscriberDocument>();
            store = new MongoDbRecoveryStateStore(
                new MongoDbChannelStore(database.Object, Options.Create(new MongoDbAsyncResponseChannelOptions { UseOwnershipLedger = false })),
                logger.For<MongoDbRecoveryStateStore>());
        }

        return storeType.GetMethod("DeserializeState", BindingFlags.Instance | BindingFlags.NonPublic)!.Invoke(store, [json, correlationId, 0]);
    }
}
