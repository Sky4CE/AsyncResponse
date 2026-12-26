using AsyncResponse.Testing;
using AsyncResponse.Transports.MongoDB;
using AsyncResponse.Transports.PostgreSQL;
using AsyncResponse.Transports.SqlServer;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using MongoDB.Bson;
using MongoDB.Driver;
using System.Diagnostics.Metrics;
using Xunit;
using Provider = AsyncResponse.Tests.Round68DbTransportTests.Provider;

namespace AsyncResponse.Tests;

/// <summary>
/// The subscribers of the database transports: messages that this process cannot take in, where the claims begin, how many
/// renewals are under way at once, when the first job is taken, and what an operator reads and measures of all that.
/// </summary>
public sealed class Round71DbTransportTests
{
    private static readonly TimeSpan Lease = TimeSpan.FromSeconds(30);

    // ---------------------------------------------------------------- messages this process cannot take in

    /// <summary>
    /// A job that has used up its attempts may be the one that kills every process that reads it. It is buried where it lies:
    /// its payload does not leave the database for that.
    /// </summary>
    [Theory]
    [InlineData(Provider.PostgreSql)]
    [InlineData(Provider.SqlServer)]
    public async Task AJobPastItsAttempts_IsBuried_WithoutItsPayloadTravelling(Provider provider)
    {
        await using var table = new DbQueueTable(provider);
        table.Publish("worn out", "", static row => row with { Attempts = 5, Headers = """{"AR-Correlation-Id":"order-1"}""" });
        table.Publish("good");

        var host = await table.StartHostAsync(static (_, _) => Task.CompletedTask);
        await table.EventuallyAsync(() => table["good"] is null, "the job behind it has run");

        Assert.Equal(["worn out"], table.Buried);
        Assert.Equal(["good"], host.Started);
        Assert.Equal(["good"], table.PayloadsSent);
    }

    /// <summary>
    /// A response over <c>MaxInboundMessageChars</c> is acknowledged without dispatch. It is not read for that either, or the
    /// limit would come after the memory has been used up. Its waiter hears of it at once and not at its timeout.
    /// </summary>
    [Theory]
    [InlineData(Provider.PostgreSql, false)]
    [InlineData(Provider.SqlServer, false)]
    [InlineData(Provider.PostgreSql, true)]
    [InlineData(Provider.SqlServer, true)]
    public async Task AResponseThatIsTooLarge_IsAcknowledgedUnread_AndItsWaiterIsTold(Provider provider, bool earlyAck)
    {
        await using var table = new DbQueueTable(provider);
        var counted = DbMeasured.Start();
        var host = await table.StartHostAsync(
            static (_, _) => Task.CompletedTask,
            new()
            {
                Application = services =>
                {
                    if (!earlyAck)
                        return;
                    services.Configure<PostgreSqlAsyncResponseTransportOptions>(static options => options.ResponseSubscriber.UseAckAfterEnqueue(1, 8, TimeSpan.FromSeconds(5)));
                    services.Configure<SqlServerAsyncResponseTransportOptions>(static options => options.ResponseSubscriber.UseAckAfterEnqueue(1, 8, TimeSpan.FromSeconds(5)));
                },
                WithTheLibrarysIngress = true,
                MaxInboundMessageChars = 1_000
            });

        var waits = host.Services.GetRequiredService<IAsyncResponseBuilder>().For<Answer>().WithTimeout(TimeSpan.FromMinutes(5)).WaitAsync(request =>
        {
            table.Publish("giant", request.CorrelationId, row => row with
            {
                Payload = $$"""{"Text":"{{new string('x', 10_000)}}"}""",
                Headers = $$"""{"AR-Correlation-Id":"{{request.CorrelationId}}"}"""
            });
            return Task.CompletedTask;
        });
        await table.EventuallyAsync(() => table["giant"] is null, "the response is settled");

        Assert.Empty(table.PayloadsSent);
        Assert.Empty(table.Buried);
        var told = await Assert.ThrowsAnyAsync<Exception>(() => waits.WaitAsync(DbQueueRig.HangGuard));
        Assert.IsNotType<TimeoutException>(told);
        Assert.Equal(1, counted["asyncresponse.ingress.oversized_messages"]);
        Assert.Contains(host.Lines.All, static line => line.Level == LogLevel.Error && line.Message.Contains("oversized", StringComparison.Ordinal));
    }

    /// <summary>
    /// While the waiter cannot be told, the response stays in the queue: its row is the last trace of the answer. Also under early ACK,
    /// which has nothing to put into its queue here.
    /// </summary>
    [Theory]
    [InlineData(Provider.PostgreSql, false)]
    [InlineData(Provider.SqlServer, false)]
    [InlineData(Provider.PostgreSql, true)]
    [InlineData(Provider.SqlServer, true)]
    public async Task AResponseThatIsTooLarge_StaysUntilItsWaiterIsTold(Provider provider, bool earlyAck)
    {
        await using var table = new DbQueueTable(provider);
        table.Publish("giant", "order-1", static row => row with { Payload = new string('x', 10_000), Headers = """{"AR-Correlation-Id":"order-1"}""" });
        var ingress = new ChannelThatIsAwayAtFirst();

        await table.StartHostAsync(static (_, _) => Task.CompletedTask, new()
        {
            Application = services =>
            {
                services.AddSingleton<IAsyncResponseIngress>(ingress);
                if (earlyAck)
                {
                    services.Configure<PostgreSqlAsyncResponseTransportOptions>(static options => options.ResponseSubscriber.UseAckAfterEnqueue(1, 8, TimeSpan.FromSeconds(5)));
                    services.Configure<SqlServerAsyncResponseTransportOptions>(static options => options.ResponseSubscriber.UseAckAfterEnqueue(1, 8, TimeSpan.FromSeconds(5)));
                }
            },
            MaxInboundMessageChars = 1_000
        });
        await table.PassUntilAsync(() => table["giant"] is null, "the response is settled");

        Assert.Equal(["order-1", "order-1"], ingress.Asked);
        Assert.Contains("release giant after 00:00:05", table.Events);
        Assert.Empty(table.Buried);
        Assert.Empty(table.PayloadsSent);
    }

    /// <summary>
    /// To refuse a response takes as long as the channel and the callback of its waiter take. Under early ACK nothing else of the user's runs
    /// in the claim loop, and it does not wait for this either. Nor does the stop, whose time belongs to the messages that are acknowledged
    /// already: the row of the other is still there, so it is given back.
    /// </summary>
    [Theory]
    [InlineData(Provider.PostgreSql)]
    [InlineData(Provider.SqlServer)]
    public async Task UnderEarlyAck_ARefusalHoldsUpNeitherTheClaimsNorTheStop(Provider provider)
    {
        await using var rig = new DbDispatcherRig(
            provider,
            static () => new TaskCompletionSource().Task,
            new() { EarlyAck = true, Responses = true, DrainTimeout = TimeSpan.FromSeconds(6) }) { IsTooLarge = static name => name == "giant" };
        await rig.DispatchAsync("runs").WaitAsync(DbQueueRig.HangGuard);
        await rig.EventuallyAsync(() => rig.Started.Contains("runs"), "the one worker has something to do");
        await rig.DispatchAsync("queued").WaitAsync(DbQueueRig.HangGuard);

        await rig.DispatchAsync("giant").WaitAsync(DbQueueRig.HangGuard);
        await rig.EventuallyAsync(() => rig.Started.Contains("giant"), "its refusal has begun");
        await rig.DispatchAsync("behind it").WaitAsync(DbQueueRig.HangGuard);
        Assert.Equal(["ack runs", "ack queued", "ack behind it"], rig.Settled);

        rig.StopTheSubscriber();
        var stopped = rig.StopAsync();
        await rig.EventuallyAsync(() => rig.Settled.Contains("release giant after 00:00:00"), "the large one has gone back");
        await stopped.WaitAsync(DbQueueRig.HangGuard);

        Assert.Equal(["queued", "behind it"], rig.Reported);
        Assert.DoesNotContain("ack giant", rig.Settled);
    }

    /// <summary>Nothing limits what a foreign writer puts into the headers, so they are measured as well.</summary>
    [Theory]
    [InlineData(Provider.PostgreSql)]
    [InlineData(Provider.SqlServer)]
    public async Task AMessageWhoseHeadersAreTooLarge_IsAcknowledgedUnread(Provider provider)
    {
        await using var table = new DbQueueTable(provider);
        table.Publish("job", "", static row => row with { Headers = $$"""{"note":"{{new string('x', 10_000)}}"}""" });
        table.Publish("good");

        var host = await table.StartHostAsync(static (_, _) => Task.CompletedTask, new() { Application = static _ => { }, MaxInboundMessageChars = 1_000 });
        await table.EventuallyAsync(() => table["good"] is null, "the job behind it has run");

        Assert.Equal(["good"], host.Started);
        Assert.Equal(["good"], table.PayloadsSent);
        Assert.Empty(table.Buried);
        Assert.Null(table["job"]);
    }

    /// <summary>
    /// Headers that were too large to be read are not kept in the dead letter: they would be too large for whoever reads that. It
    /// has the queue and the reason in their place.
    /// </summary>
    [Theory]
    [InlineData(Provider.PostgreSql)]
    [InlineData(Provider.SqlServer)]
    public async Task ADeadLetterWhoseHeadersWereTooLarge_HasTheReasonInTheirPlace(Provider provider)
    {
        await using var table = new DbQueueTable(provider);
        table.Publish("worn out", "", static row => row with { Attempts = 5, Headers = $$"""{"note":"{{new string('x', 10_000)}}"}""" });
        table.Publish("good");

        await table.StartHostAsync(static (_, _) => Task.CompletedTask, new() { Application = static _ => { }, MaxInboundMessageChars = 1_000 });
        await table.EventuallyAsync(() => table["good"] is null, "the job behind it has run");

        Assert.Equal(["worn out"], table.Buried);
        var headers = Assert.Single(table.BuriedHeaders);
        Assert.Contains("AR-DeadLetter-Reason", headers, StringComparison.Ordinal);
        Assert.Contains("AR-DeadLetter-Source-Queue", headers, StringComparison.Ordinal);
        Assert.DoesNotContain("note", headers, StringComparison.Ordinal);
    }

    /// <summary>
    /// The databases count bytes and the limit counts characters. A message as long as the limit gets through whatever its
    /// characters are, and one behind a limit that is switched off does so at any length.
    /// </summary>
    [Theory]
    [InlineData(Provider.PostgreSql, 1_000, 1_000)]
    [InlineData(Provider.SqlServer, 1_000, 1_000)]
    [InlineData(Provider.PostgreSql, null, 200_000)]
    [InlineData(Provider.SqlServer, null, 200_000)]
    public async Task AMessageWithinTheLimit_IsTaken_WhateverItsCharacters(Provider provider, int? limit, int length)
    {
        await using var table = new DbQueueTable(provider);
        table.Publish("job", "", row => row with { Payload = '"' + new string('€', length - 2) + '"' }); // three bytes each in UTF-8

        var host = await table.StartHostAsync(static (_, _) => Task.CompletedTask, new() { Application = static _ => { }, MaxInboundMessageChars = limit });
        await table.EventuallyAsync(() => table["job"] is null, "the job has run");

        Assert.Equal(["job"], host.Started);
    }

    /// <summary>
    /// In a database whose encoding is not UTF-8, PostgreSQL refuses to send a text that has no equivalent there, and takes
    /// the claim back with that. The row would be the first in line for every claim from then on.
    /// </summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task ARowThatPostgreSqlCannotSend_IsBuried_AndTheQueueGoesOn(bool deadLetterEnabled)
    {
        await using var table = new DbQueueTable(Provider.PostgreSql);
        var counted = DbMeasured.Start();
        table.Publish("cut", "", static row => row with { CannotBeSent = true });
        table.Publish("good");

        var host = await table.StartHostAsync(
            static (_, _) => Task.CompletedTask,
            deadLetterEnabled ? null : new() { Application = static services => services.Configure<PostgreSqlAsyncResponseTransportOptions>(static options => options.DeadLetterEnabled = false) });
        await table.EventuallyAsync(() => table["good"] is null || host.Failures > 3, "the job behind it has run, or the subscriber keeps failing");

        Assert.Equal(["good"], host.Started);
        Assert.Equal(deadLetterEnabled ? ["cut"] : [], table.Buried);
        Assert.Null(table["cut"]);
        Assert.Equal(0, host.Failures);
        Assert.Equal(deadLetterEnabled ? 1 : 0, counted["asyncresponse.transport.dead_lettered", "postgresql", "worker"]);
    }

    /// <summary>The claim that leaves the documents out may collide with a peer's like any other, and is made again like any other.</summary>
    [Fact]
    public async Task ARowThatPostgreSqlCannotSend_IsBuried_AlsoAfterACollision()
    {
        await using var table = new DbQueueTable(Provider.PostgreSql);
        var claims = 0;
        table.RefusesClaim = () => Interlocked.Increment(ref claims) == 2 ? "40001" : null; // The first one finds out that the row cannot be sent.
        table.Publish("cut", "", static row => row with { CannotBeSent = true });
        table.Publish("good");

        var host = await table.StartHostAsync(static (_, _) => Task.CompletedTask);
        await table.EventuallyAsync(() => table["good"] is null, "the job behind it has run");

        Assert.Equal(["cut"], table.Buried);
        Assert.Equal(["good"], host.Started);
        Assert.Equal(0, host.Failures);
    }

    /// <summary>
    /// What a writer that cuts a string by bytes leaves in MongoDB is no text. The document is one that cannot be read, like any other:
    /// it goes to the dead letters on sight, and the queue goes on.
    /// </summary>
    [Fact]
    public async Task ADocumentWithACutCharacter_IsBuried_AndTheQueueGoesOn()
    {
        await using var table = new DbQueueTable(Provider.MongoDb);
        var counted = DbMeasured.Start();
        table.Publish("cut", "", static row => row with { IsCut = true, Headers = """{"AR-Correlation-Id":"order-1"}""" });
        table.Publish("good");

        var host = await table.StartHostAsync(static (_, _) => Task.CompletedTask);
        await table.EventuallyAsync(() => table["good"] is null, "the job behind it has run");

        Assert.Equal(0, host.Failures);
        Assert.Equal(["good"], host.Started);
        Assert.Equal(["cut"], table.Buried);
        var copy = Assert.Single(table.Copies);
        Assert.Contains('\uFFFD', copy["payload"]["$literal"].AsString);
        Assert.Contains("order-1", copy["headers"].ToJson(), StringComparison.Ordinal);
        Assert.Equal(1, counted["asyncresponse.transport.dead_lettered", "mongodb", "worker"]);
    }

    /// <summary>A document whose payload is <c>null</c> has nothing to run, and no attempt changes that.</summary>
    [Fact]
    public async Task ADocumentWithoutAPayload_IsBuriedOnSight()
    {
        await using var table = new DbQueueTable(Provider.MongoDb);
        table.Publish("nothing", "", static row => row with { PayloadAs = BsonNull.Value });
        table.Publish("good");

        var host = await table.StartHostAsync(static (_, _) => Task.CompletedTask);
        await table.EventuallyAsync(() => table["good"] is null, "the job behind it has run");

        Assert.Equal(["good"], host.Started);
        Assert.Equal(["nothing"], table.Buried);
    }

    /// <summary>
    /// The server stores documents that are nested more deeply than the driver writes. A payload like that is no text either, and
    /// is kept as JSON.
    /// </summary>
    [Fact]
    public async Task ADeeplyNestedPayload_IsKeptInTheDeadLetter()
    {
        await using var table = new DbQueueTable(Provider.MongoDb);
        var nested = new BsonDocument("level", "innermost");
        for (var level = 0; level < 150; level++)
            nested = new BsonDocument("level", nested);
        table.Publish("nested", "", row => row with { PayloadAs = nested });
        table.Publish("good");

        var host = await table.StartHostAsync(static (_, _) => Task.CompletedTask);
        await table.EventuallyAsync(() => table["good"] is null, "the job behind it has run");

        Assert.Equal(["good"], host.Started);
        Assert.Equal(["nested"], table.Buried);
        Assert.Contains("innermost", Assert.Single(table.Copies)["payload"]["$literal"].AsString, StringComparison.Ordinal);
    }

    /// <summary>
    /// A document can be so close to the largest size that the fields of a claim do not fit into it. MongoDB refuses the
    /// claim of the whole queue then, for as long as that document is the first in line.
    /// </summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task ADocumentWithoutRoomForAClaim_DoesNotStopTheQueue(bool emptyingItHelps)
    {
        await using var table = new DbQueueTable(Provider.MongoDb);
        table.Publish("full", "", row => row with { Room = emptyingItHelps ? DbQueueTable.Room.OnceEmptied : DbQueueTable.Room.None, Headers = """{"AR-Correlation-Id":"order-1"}""" });
        table.Publish("good");

        var host = await table.StartHostAsync(static (_, _) => Task.CompletedTask);
        await table.EventuallyAsync(() => table["good"] is null, "the job behind it has run");

        Assert.Equal(["good"], host.Started);
        Assert.Null(table["full"]);
        Assert.Equal(0, host.Failures);
        if (emptyingItHelps)
        {
            var copy = Assert.Single(table.Copies);
            Assert.Contains("order-1", copy["headers"].ToJson(), StringComparison.Ordinal);
            Assert.Contains("no room", copy["dead_letter_reason"].ToJson(), StringComparison.Ordinal);
        }
        else
        {
            Assert.Contains(host.Log.Messages, static line => line.Contains("_id so large", StringComparison.Ordinal));
        }
    }

    /// <summary>
    /// MongoDB takes documents of up to 16 MB, and a dead letter is larger than its source: it carries the reason, and a payload
    /// that is no text becomes one. Where it does not fit, it is written without the payload and says so, and the source still goes.
    /// </summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task ADeadLetterThatDoesNotFit_IsWrittenWithoutItsPayload(bool cannotBeRead)
    {
        const int size = 2_000_000;
        await using var table = new DbQueueTable(Provider.MongoDb);
        table.RefusesCopy = copy => copy.TryGetValue("payload", out var payload) && LengthOf(payload) < size
            ? null
            : cannotBeRead
                ? new MongoCommandException(
                    MongoReplicationTimeouts.Connection, "Command findAndModify failed: Tried to create string longer than 16MB.", new BsonDocument(),
                    new BsonDocument { ["ok"] = 0, ["code"] = 16493, ["errmsg"] = "Tried to create string longer than 16MB" })
                : UpdateRefusal(17419, "Resulting document after update is larger than 16777216");
        table.Publish("giant", "", row => row with
        {
            Payload = cannotBeRead ? row.Payload : new string('x', size),
            PayloadAs = cannotBeRead ? new BsonDocument("data", new string('x', size)) : null,
            Headers = """{"AR-Correlation-Id":"order-1"}"""
        });
        table.Publish("good");

        var host = await table.StartHostAsync(
            static (_, name) => name == "giant" ? throw new InvalidOperationException("the job failed") : Task.CompletedTask,
            new() { MaxDeliveryAttempts = 1 });
        await table.EventuallyAsync(() => table["good"] is null, "the job behind it has run");
        await table.EventuallyAsync(
            () => table["giant"] is null || host.Failures > 0 || table.Events.Contains("release giant after 00:00:05"), "the large one has gone, or is to come back");

        Assert.Equal(["giant"], table.Buried);
        Assert.Equal(0, host.Failures);
        var copy = Assert.Single(table.Copies);
        Assert.Equal(0, LengthOf(copy["payload"]));
        Assert.Contains("order-1", copy["headers"].ToJson(), StringComparison.Ordinal);
        Assert.Contains("payload", copy["dead_letter_reason"].ToJson(), StringComparison.Ordinal);

        static int LengthOf(BsonValue payload) => (payload is BsonDocument literal ? literal["$literal"] : payload).AsString.Length;
    }

    /// <summary>
    /// The payload of a message is dropped for its size alone. An operator who ends the burial on the server, or a right that was missing
    /// for a moment, costs only this attempt to bury it: the document is the last trace of the job.
    /// </summary>
    [Fact]
    public async Task ABurialThatIsRefusedForAnotherReason_KeepsThePayload()
    {
        const int size = 2_000_000;
        await using var table = new DbQueueTable(Provider.MongoDb);
        var refusals = 1;
        table.RefusesCopy = _ => Interlocked.Decrement(ref refusals) >= 0 ? UpdateRefusal(11601, "operation was interrupted") : null;
        table.Publish("giant", "", row => row with { Payload = new string('x', size) });

        await table.StartHostAsync(static (_, _) => throw new InvalidOperationException("the job failed"), new() { MaxDeliveryAttempts = 1 });
        await table.PassUntilAsync(() => table.Buried.Length > 0, "the job has been buried by the next attempt");

        Assert.Equal(["claim giant #1", "release giant after 00:00:05", "claim giant #2", "bury giant"], table.Events);
        Assert.False(Assert.Single(table.Copies).Contains("payload"), "The burial has changed the payload.");
    }

    /// <summary>What the driver throws when the server has refused an update of one document.</summary>
    private static MongoWriteException UpdateRefusal(int code, string message)
        => new(
            MongoReplicationTimeouts.Connection,
            (WriteError)Activator.CreateInstance(
                typeof(WriteError),
                System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic,
                binder: null,
                [ServerErrorCategory.Uncategorized, code, message, new BsonDocument()],
                culture: null)!,
            writeConcernError: null,
            innerException: null);

    // ---------------------------------------------------------------- where a claim begins

    /// <summary>
    /// The rows of finished jobs stay in the index for as long as a transaction is open that began before they went. A claim
    /// that began at the front each time would read all of them, more with every job, until that transaction ends.
    /// </summary>
    [Theory]
    [InlineData(Provider.PostgreSql)]
    [InlineData(Provider.SqlServer)]
    public async Task FinishedJobs_AreNotPassedOverByEveryClaim(Provider provider)
    {
        const int jobs = 60;
        await using var table = new DbQueueTable(provider);
        for (var job = 0; job < jobs; job++)
        {
            table.Publish($"job {job}");
            table.Clock.Advance(TimeSpan.FromSeconds(2));
        }

        // Not once the queue is empty: while there is nothing to do, every second claim is a look from the front.
        var read = -1;
        var host = await table.StartHostAsync((_, name) =>
        {
            if (name == $"job {jobs - 1}")
                Volatile.Write(ref read, table.FinishedRowsRead);
            return Task.CompletedTask;
        });
        await table.EventuallyAsync(() => Volatile.Read(ref read) >= 0, "every job has run");

        // From the front each time, the claims of n jobs pass over half of n squared.
        Assert.Equal(jobs, host.Started.Length);
        Assert.InRange(read, 0, 4 * jobs);
    }

    /// <summary>
    /// A row can become visible before the place at which the claims have arrived: its transaction took long to commit, or its
    /// host has died. While there is nothing from that place on, every second claim looks from the front, so such a row does not wait.
    /// </summary>
    [Theory]
    [InlineData(Provider.PostgreSql)]
    [InlineData(Provider.SqlServer)]
    public async Task AJobThatWasCommittedLate_IsFoundAtOnce(Provider provider)
    {
        await using var table = new DbQueueTable(provider);
        var began = table.Clock.GetUtcNow();
        table.Clock.Advance(TimeSpan.FromMinutes(1));
        table.Publish("first");
        var host = await table.StartHostAsync(static (_, _) => Task.CompletedTask);
        await table.EventuallyAsync(() => table["first"] is null, "the first job has run");

        table.Publish("late", "", row => row with { AvailableAt = began });

        await table.EventuallyAsync(() => table["late"] is null, "the late one has run");
        Assert.Equal(["first", "late"], host.Started);
    }

    /// <summary>
    /// And under a steady load, where there is always something from that place on, the claims look from the front once a second.
    /// </summary>
    [Theory]
    [InlineData(Provider.PostgreSql)]
    [InlineData(Provider.SqlServer)]
    public async Task UnderSteadyLoad_TheFrontIsLookedAt_OnceASecond(Provider provider)
    {
        await using var table = new DbQueueTable(provider);
        var began = table.Clock.GetUtcNow();
        table.Clock.Advance(TimeSpan.FromMinutes(1));
        for (var job = 0; job < 5; job++)
            table.Publish($"job {job}");

        // Each job brings the next one, so the queue never runs dry.
        var published = 5;
        var host = await table.StartHostAsync((_, name) =>
        {
            if (name == "late")
                return Task.CompletedTask;
            if (name == "job 3")
                table.Publish("late", "", row => row with { AvailableAt = began });
            if (published < 200)
                table.Publish($"job {published++}");
            table.Clock.Advance(TimeSpan.FromMilliseconds(100));
            return Task.CompletedTask;
        });

        await table.EventuallyAsync(() => host.Started.Contains("late"), "the late job has run");
        Assert.InRange(Array.IndexOf(host.Started, "late"), 4, 3 + 15); // within a second or so of its commit
    }

    /// <summary>
    /// Beside a long transaction a look from the front reads every job that was finished since. While no jobs come, the pause before the
    /// next one is as long as it is since the last job, up to a minute. So an idle subscriber costs the database next to nothing.
    /// </summary>
    [Theory]
    [InlineData(Provider.PostgreSql)]
    [InlineData(Provider.SqlServer)]
    public async Task WhileNoJobsCome_TheFrontIsLookedAtLessAndLessOften(Provider provider)
    {
        await using var table = new DbQueueTable(provider) { FrontTakes = TimeSpan.FromMilliseconds(160) };
        table.Publish("job");
        var host = await table.StartHostAsync(static (_, _) => Task.CompletedTask);
        await table.EventuallyAsync(() => table["job"] is null, "the job has run");

        // A claim a second, for two minutes. A tenth of the time would be sixty looks.
        var (looks, claims) = (table.FrontLooks, table.ClaimsOf("worker"));
        table.OnClaim = _ => table.Clock.Advance(TimeSpan.FromSeconds(1));
        await table.EventuallyAsync(() => table.ClaimsOf("worker") >= claims + 120, "two minutes have passed");

        Assert.InRange(table.FrontLooks - looks, 4, 11);
    }

    /// <summary>A subscriber that has found no job yet needs none for that: it has seen that there was nothing.</summary>
    [Theory]
    [InlineData(Provider.PostgreSql)]
    [InlineData(Provider.SqlServer)]
    public async Task ASubscriberThatHasNotFoundAJobYet_DoesNotLookFromTheFrontEachTime(Provider provider)
    {
        await using var table = new DbQueueTable(provider) { FrontTakes = TimeSpan.FromMilliseconds(160) };
        table.PeersFinish(100);
        table.Clock.Advance(TimeSpan.FromSeconds(10));
        table.OnClaim = _ => table.Clock.Advance(TimeSpan.FromSeconds(1));

        await table.StartHostAsync(static (_, _) => Task.CompletedTask);
        await table.EventuallyAsync(() => table.ClaimsOf("worker") >= 30, "it has claimed for half a minute");

        Assert.InRange(table.FrontLooks, 1, 9);
        Assert.InRange(table.FinishedRowsRead, 1, 9 * 100);
    }

    /// <summary>
    /// The other hosts have run all jobs of the last hours, and this one has found none. Its claims do not begin at the last job
    /// that it did find, or they would read all of theirs each time.
    /// </summary>
    [Theory]
    [InlineData(Provider.PostgreSql)]
    [InlineData(Provider.SqlServer)]
    public async Task ASubscriberThatFindsNothingForLong_DoesNotReadTheJobsOfTheOthersEachTime(Provider provider)
    {
        await using var table = new DbQueueTable(provider) { FrontTakes = TimeSpan.FromMilliseconds(160) };
        table.Publish("job");
        await table.StartHostAsync(static (_, _) => Task.CompletedTask);
        await table.EventuallyAsync(() => table["job"] is null, "the job has run");

        table.Clock.Advance(TimeSpan.FromHours(1));
        table.PeersFinish(100);
        table.Clock.Advance(TimeSpan.FromMinutes(2));
        var claims = table.ClaimsOf("worker");
        await table.EventuallyAsync(() => table.ClaimsOf("worker") >= claims + 5, "it has seen that there is nothing");

        table.Clock.Advance(TimeSpan.FromMinutes(2));
        var (looks, read) = (table.FrontLooks, table.FinishedRowsRead);
        claims = table.ClaimsOf("worker");
        await table.EventuallyAsync(() => table.ClaimsOf("worker") >= claims + 50, "it has claimed fifty times more");

        // What the looks from the front read, and nothing else.
        Assert.InRange(table.FinishedRowsRead - read, 0, (table.FrontLooks - looks + 1) * 101);
        Assert.InRange(table.FrontLooks - looks, 0, 3);
    }

    /// <summary>
    /// Even beside a long transaction a job waits for no look from the front as long as no later one has been found: however long its
    /// transaction has taken to commit, up to a minute.
    /// </summary>
    [Theory]
    [InlineData(Provider.PostgreSql)]
    [InlineData(Provider.SqlServer)]
    public async Task ALateJob_IsFoundAtOnce_WhileNoLaterOneHasBeen(Provider provider)
    {
        await using var table = new DbQueueTable(provider) { FrontTakes = TimeSpan.FromMilliseconds(160) };
        table.Publish("first");
        var host = await table.StartHostAsync(static (_, _) => Task.CompletedTask);
        await table.EventuallyAsync(() => table["first"] is null, "the first job has run");

        table.OnClaim = _ => table.Clock.Advance(TimeSpan.FromSeconds(1));
        var claims = table.ClaimsOf("worker");
        await table.EventuallyAsync(() => table.ClaimsOf("worker") >= claims + 50, "nothing has come for fifty seconds");

        // From here on the clock stands still, so no look from the front falls due that was not due already.
        var looks = -1;
        table.OnClaim = name =>
        {
            if (name == "late")
                looks = table.FrontLooks - looks;
        };
        claims = table.ClaimsOf("worker");
        await table.EventuallyAsync(() => table.ClaimsOf("worker") >= claims + 3, "the clock stands still");
        looks = table.FrontLooks;

        table.Publish("late", "", row => row with { AvailableAt = table.Clock.GetUtcNow() - TimeSpan.FromSeconds(40) });
        await table.EventuallyAsync(() => table["late"] is null, "the late one has run");

        Assert.Equal(["first", "late"], host.Started);
        Assert.Equal(0, looks); // between its publish and its claim
    }

    /// <summary>
    /// With enough finished jobs in front the look from there takes longer than a claim may, and fails each time. The claims go on
    /// with what is ahead.
    /// </summary>
    [Theory]
    [InlineData(Provider.PostgreSql)]
    [InlineData(Provider.SqlServer)]
    public async Task ALookFromTheFrontThatAlwaysFails_DoesNotStopTheQueue(Provider provider)
    {
        await using var table = new DbQueueTable(provider);
        table.Publish("first");
        var host = await table.StartHostAsync(static (_, _) => Task.CompletedTask);
        await table.EventuallyAsync(() => table["first"] is null, "the claims have a place to begin at");

        table.FrontTakesTooLong = true;
        await table.EventuallyAsync(() => host.Failures > 0, "a look from the front has failed");
        table.Publish("second");
        await table.EventuallyAsync(() => table["second"] is null, "the job that is ahead has run");

        Assert.Equal(["first", "second"], host.Started);
    }

    // ---------------------------------------------------------------- collisions

    /// <summary>
    /// Where the default isolation level is above READ COMMITTED, PostgreSQL refuses a claim whose row a peer has taken in the
    /// same instant, and SQL Server ends one of two in a deadlock. Nothing was changed by it, so the claim is simply made again.
    /// </summary>
    [Theory]
    [InlineData(Provider.PostgreSql, "40001")]
    [InlineData(Provider.PostgreSql, "40P01")]
    [InlineData(Provider.SqlServer, "1205")]
    public async Task AClaimThatCollidesWithAnother_IsMadeAgainAtOnce(Provider provider, string error)
    {
        await using var table = new DbQueueTable(provider);
        var left = 5;
        table.RefusesClaim = () => Interlocked.Decrement(ref left) >= 0 ? error : null;
        table.Publish("job");

        var host = await table.StartHostAsync(static (_, _) => Task.CompletedTask);
        await table.EventuallyAsync(() => table["job"] is null, "the job has run");

        Assert.Equal(0, host.Failures);
        Assert.Equal(["job"], host.Started);
    }

    /// <summary>But not without end: a claim that keeps being refused fails like any other, and the subscriber takes its pauses.</summary>
    [Theory]
    [InlineData(Provider.PostgreSql, "40001")]
    [InlineData(Provider.SqlServer, "1205")]
    public async Task AClaimThatKeepsColliding_FailsAfterSomeTries(Provider provider, string error)
    {
        await using var table = new DbQueueTable(provider);
        var refused = 0;
        table.RefusesClaim = () =>
        {
            Interlocked.Increment(ref refused);
            return error;
        };

        var host = await table.StartHostAsync(static (_, _) => Task.CompletedTask);
        await table.EventuallyAsync(() => host.Failures >= 2, "the subscriber has failed twice");

        Assert.InRange(Volatile.Read(ref refused) / host.Failures, 1, 20);
    }

    // ---------------------------------------------------------------- the renewals of many

    /// <summary>
    /// After an outage the first renewal that gets through sends all the others at once, before a peer claims their rows. A
    /// few at a time are enough for that. All together would take every connection of the pool, and of the server.
    /// </summary>
    [Theory]
    [InlineData(Provider.PostgreSql)]
    [InlineData(Provider.SqlServer)]
    [InlineData(Provider.MongoDb)]
    public async Task TheRenewalsThatAreDueTogether_AreSentAFewAtATime(Provider provider)
    {
        const int flows = 200;
        var (away, underWay, most, landed) = (false, 0, 0, 0);
        await using var rig = new DbDispatcherRig(provider, static () => new TaskCompletionSource().Task, new() { MaxConcurrency = flows + 1 });
        rig.Renew = async _ =>
        {
            if (Volatile.Read(ref away))
                throw new TimeoutException("the database is away");

            var now = Interlocked.Increment(ref underWay);
            InterlockedMax(ref most, now);
            await Task.Delay(1);
            Interlocked.Decrement(ref underWay);
            Interlocked.Increment(ref landed);
            return true;
        };
        for (var flow = 0; flow < flows; flow++)
            await rig.DispatchAsync($"flow {flow}").WaitAsync(DbQueueRig.HangGuard);
        await rig.EventuallyAsync(() => rig.Started.Length == flows, "all of them are in hand");

        Volatile.Write(ref away, true);
        for (var second = 0; second < 15; second++)
        {
            rig.Clock.Advance(TimeSpan.FromSeconds(1));
            await Task.Delay(10);
        }

        Assert.Equal(0, Volatile.Read(ref landed));
        Volatile.Write(ref away, false);
        for (var step = 0; Volatile.Read(ref landed) < flows; step++)
        {
            Assert.True(step < 3_000, $"only {landed} of {flows} renewals have landed");
            if (Volatile.Read(ref landed) == 0)
                rig.Clock.Advance(TimeSpan.FromMilliseconds(100));
            await Task.Delay(10);
        }

        // Sixteen, and as many again for each second that the clock was moved before the first of them landed.
        Assert.InRange(Volatile.Read(ref most), 1, 64);
    }

    /// <summary>
    /// A renewal on a connection that has died without a word keeps its place until it is given up, ten seconds later. When all
    /// places are taken like that, the others do not lose their leases over it.
    /// </summary>
    [Theory]
    [InlineData(Provider.PostgreSql)]
    [InlineData(Provider.SqlServer)]
    [InlineData(Provider.MongoDb)]
    public async Task RenewalsThatHang_DoNotHoldUpTheOthers(Provider provider)
    {
        const int flows = 60, hanging = 16;
        var (sent, landed) = (0, 0);
        await using var rig = new DbDispatcherRig(provider, static () => new TaskCompletionSource().Task, new() { MaxConcurrency = flows + 1 });
        rig.Renew = async token =>
        {
            if (Interlocked.Increment(ref sent) <= hanging)
                await Task.Delay(Timeout.Infinite, token);
            Interlocked.Increment(ref landed);
            return true;
        };
        for (var flow = 0; flow < flows; flow++)
            await rig.DispatchAsync($"flow {flow}").WaitAsync(DbQueueRig.HangGuard);
        await rig.EventuallyAsync(() => rig.Started.Length == flows, "all of them are in hand");

        for (var step = 0; Volatile.Read(ref landed) < flows - hanging; step++)
        {
            Assert.True(step < 1_500, $"only {landed} renewals have landed");
            if (Volatile.Read(ref landed) == 0)
                rig.Clock.Advance(TimeSpan.FromMilliseconds(100));
            await Task.Delay(20); // slowly, so that a busy machine does not count as a wait of the renewals
        }

        // Due after ten seconds, and a second later the first one goes ahead of those that hang.
        Assert.InRange(rig.Elapsed, Lease / 3, (Lease / 3) + TimeSpan.FromSeconds(8));
    }

    /// <summary>
    /// A primary that has vanished leaves the idle connections of the pool dead. A renewal that gets one of them is given up only after a
    /// third of the lease. Even with a hundred deliveries in hand and sixty such connections, each has its next try before the lease ends.
    /// </summary>
    [Theory]
    [InlineData(Provider.PostgreSql)]
    [InlineData(Provider.SqlServer)]
    [InlineData(Provider.MongoDb)]
    public async Task DeadConnections_CostNoDeliveryItsLease(Provider provider)
    {
        const int flows = 100;
        var (dead, tries) = (60, 0);
        var landed = new System.Collections.Concurrent.ConcurrentDictionary<string, TimeSpan>();
        await using var rig = new DbDispatcherRig(provider, static () => new TaskCompletionSource().Task, new() { MaxConcurrency = flows + 1 });
        rig.RenewOf = name =>
        {
            Interlocked.Increment(ref tries);
            if (Interlocked.Decrement(ref dead) >= 0)
                return new ValueTask<bool>(new TaskCompletionSource<bool>().Task);

            landed.TryAdd(name, rig.Elapsed);
            return ValueTask.FromResult(true);
        };
        for (var flow = 0; flow < flows; flow++)
            await rig.DispatchAsync($"flow {flow}").WaitAsync(DbQueueRig.HangGuard);
        await rig.EventuallyAsync(() => rig.Started.Length == flows, "all of them are in hand");

        // The clock moves by a second, and only once nothing has been sent or given up for a while. The last renewal lands after 24 s then.
        // It takes six steps to get there: its turn, the try that is given up, the next one. The machine may be late for each of them.
        rig.Clock.Advance(Lease / 3);
        while (landed.Count < flows && rig.Elapsed < 2 * Lease)
        {
            for (var (seen, quiet) = (-1, 0); quiet < 5; quiet++)
            {
                await Task.Delay(10);
                var moves = Volatile.Read(ref tries) + rig.Log.Messages.Count;
                if (moves != seen)
                    (seen, quiet) = (moves, -1);
            }

            rig.Clock.Advance(TimeSpan.FromSeconds(1));
        }

        Assert.Equal(flows, landed.Count);
        Assert.InRange(landed.Values.Max(), Lease / 3, Lease);
    }

    /// <summary>
    /// A flow that goes on after its wait is told so only once its row counts the delivery again. That renewal goes ahead of those that nobody
    /// waits for: however many of them there are, they take their time on a slow database. It may be in line with them already, as an ordinary one.
    /// </summary>
    [Theory]
    [InlineData(Provider.PostgreSql, false)]
    [InlineData(Provider.SqlServer, false)]
    [InlineData(Provider.MongoDb, false)]
    [InlineData(Provider.PostgreSql, true)]
    [InlineData(Provider.SqlServer, true)]
    [InlineData(Provider.MongoDb, true)]
    public async Task AFlowThatGoesOn_DoesNotWaitBehindTheRenewalsOfOthers(Provider provider, bool isInLine)
    {
        var (answer, wentOn) = (new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously), 0);
        await using var rig = SlowDatabase(provider, others: 100, async name =>
        {
            if (name != "flow")
                return;
            var slot = DeliverySlot.Current!;
            slot.Leave();
            await answer.Task;
            await slot.ReturnAsync(CancellationToken.None);
            Interlocked.Increment(ref wentOn);
        }, out var asked);
        await rig.DispatchAsync("other 0").WaitAsync(DbQueueRig.HangGuard);
        for (var other = 1; other < 100; other++)
            await rig.DispatchAsync($"other {other}").WaitAsync(DbQueueRig.HangGuard);
        await rig.EventuallyAsync(() => rig.Started.Length == 100, "the others are in hand");

        // The flow's next renewal is due 7.5 to 10 s after the one that says that it only waits: before the 13th second, but not before the
        // others stand in line, or after it.
        rig.Clock.Advance(TimeSpan.FromSeconds(isInLine ? 3 : 5));
        await rig.DispatchAsync("flow").WaitAsync(DbQueueRig.HangGuard);
        await rig.EventuallyAsync(() => asked("flow") == 1, "the row says that the flow only waits");

        // The others are due after ten seconds, sixteen in each. None of them is answered.
        while (rig.Elapsed < TimeSpan.FromSeconds(isInLine ? 13 : 10))
        {
            var before = asked(null);
            rig.Clock.Advance(TimeSpan.FromSeconds(1));
            if (rig.Elapsed >= TimeSpan.FromSeconds(10))
                await rig.EventuallyAsync(() => asked(null) >= before + 16, "sixteen more have been sent");
        }

        Assert.Equal((1, 0), (asked("flow"), Volatile.Read(ref wentOn)));
        answer.SetResult();
        await rig.EventuallyAsync(() => Volatile.Read(ref wentOn) == 1, "the flow has gone on, and the clock has not moved");
        Assert.Equal(2, asked("flow"));
    }

    /// <summary>Nor does a job that is to start once the row of a flow says that this only waits.</summary>
    [Theory]
    [InlineData(Provider.PostgreSql)]
    [InlineData(Provider.SqlServer)]
    [InlineData(Provider.MongoDb)]
    public async Task AJobBehindANewWait_DoesNotWaitBehindTheRenewalsOfOthers(Provider provider)
    {
        await using var rig = SlowDatabase(provider, others: 100, static name =>
        {
            if (name == "flow")
                DeliverySlot.Current!.Leave();
            return Task.CompletedTask;
        }, out var asked);
        for (var other = 0; other < 100; other++)
            await rig.DispatchAsync($"other {other}").WaitAsync(DbQueueRig.HangGuard);
        await rig.EventuallyAsync(() => rig.Started.Length == 100, "the others are in hand");
        rig.Clock.Advance(Lease / 3);
        await rig.EventuallyAsync(() => asked(null) >= 16, "as many of their renewals are out as there are places");

        await rig.DispatchAsync("flow").WaitAsync(DbQueueRig.HangGuard);
        _ = rig.DispatchAsync("job"); // It takes the last place, so nothing more may be claimed.

        await rig.EventuallyAsync(() => rig.Started.Contains("job"), "the job has started, and the clock has not moved");
        Assert.Equal(1, asked("flow"));
    }

    /// <summary>
    /// A subscriber on a database that answers no renewal but those of the delivery "flow". There is one place more than for the
    /// <paramref name="others"/>, whose jobs run until the end of the test.
    /// </summary>
    /// <param name="provider">Whose dispatcher.</param>
    /// <param name="others">How many jobs run beside.</param>
    /// <param name="handle">What the others do before that.</param>
    /// <param name="asked">How many renewals were sent for the delivery of this name, or of all together for <c>null</c>.</param>
    private static DbDispatcherRig SlowDatabase(Provider provider, int others, Func<string, Task> handle, out Func<string?, int> asked)
    {
        var sent = new System.Collections.Concurrent.ConcurrentQueue<string>();
        asked = name => name is null ? sent.Count : sent.Count(known => known == name);
        var rig = new DbDispatcherRig(
            provider,
            async name =>
            {
                await handle(name);
                await new TaskCompletionSource().Task;
            },
            new() { MaxConcurrency = others + 1 });
        rig.RenewOf = name =>
        {
            sent.Enqueue(name);
            return name == "flow" ? ValueTask.FromResult(true) : new ValueTask<bool>(new TaskCompletionSource<bool>().Task);
        };
        return rig;
    }

    /// <summary>
    /// On a database that hardly answers, sixteen in each second would come too late for some. A renewal goes out without its turn while its
    /// lease still leaves time for one more try after it.
    /// </summary>
    [Theory]
    [InlineData(Provider.PostgreSql)]
    [InlineData(Provider.SqlServer)]
    [InlineData(Provider.MongoDb)]
    public async Task ARenewalWhoseLeaseIsAboutToEnd_DoesNotWaitForItsTurn(Provider provider)
    {
        const int flows = 300;
        var asked = new System.Collections.Concurrent.ConcurrentDictionary<string, byte>();
        await using var rig = new DbDispatcherRig(provider, static () => new TaskCompletionSource().Task, new() { MaxConcurrency = flows + 1 });
        rig.RenewOf = name =>
        {
            asked.TryAdd(name, 0);
            return new ValueTask<bool>(new TaskCompletionSource<bool>().Task);
        };
        for (var flow = 0; flow < flows; flow++)
            await rig.DispatchAsync($"flow {flow}").WaitAsync(DbQueueRig.HangGuard);
        await rig.EventuallyAsync(() => rig.Started.Length == flows, "all of them are in hand");

        // All are due after a third of the lease, and sixteen go out in each second.
        rig.Clock.Advance(Lease / 3);
        await rig.EventuallyAsync(() => asked.Count >= 16, "the first ones are out");
        await SecondsAsync(untilElapsed: TimeSpan.FromSeconds(17));
        Assert.InRange(asked.Count, 16, 8 * 16);

        // A try may take ten seconds, and the one after it needs some time as well.
        await SecondsAsync(untilElapsed: TimeSpan.FromSeconds(19));
        await rig.EventuallyAsync(() => asked.Count == flows, "each of them has been sent in time for another try");

        async Task SecondsAsync(TimeSpan untilElapsed)
        {
            while (rig.Elapsed < untilElapsed)
            {
                await Task.Delay(50);
                rig.Clock.Advance(TimeSpan.FromSeconds(1));
            }
        }
    }

    /// <summary>
    /// What has once been renewed together would be due together ever after. Each next renewal is due at a moment of its own, so they
    /// spread over time again.
    /// </summary>
    [Theory]
    [InlineData(Provider.PostgreSql)]
    [InlineData(Provider.SqlServer)]
    [InlineData(Provider.MongoDb)]
    public async Task RenewalsThatWereSentTogether_SpreadOverTheInterval(Provider provider)
    {
        const int flows = 100;
        var sent = new System.Collections.Concurrent.ConcurrentQueue<TimeSpan>();
        await using var rig = new DbDispatcherRig(provider, static () => new TaskCompletionSource().Task, new() { MaxConcurrency = flows + 1 });
        rig.Renew = _ =>
        {
            sent.Enqueue(rig.Elapsed);
            return ValueTask.FromResult(true);
        };
        for (var flow = 0; flow < flows; flow++)
            await rig.DispatchAsync($"flow {flow}").WaitAsync(DbQueueRig.HangGuard);
        await rig.EventuallyAsync(() => rig.Started.Length == flows, "all of them are in hand");

        while (sent.Count < 10 * flows)
        {
            var before = sent.Count;
            await rig.EventuallyAsync(() => rig.Clock.NextTimerDueAt is not null, "the next renewal is due at some time");
            rig.Clock.AdvanceTo(rig.Clock.NextTimerDueAt!.Value);
            await rig.EventuallyAsync(() => sent.Count > before, "it has been sent");
        }

        var together = sent.Skip(9 * flows).GroupBy(static at => (long)(at.TotalMilliseconds / 250)).Max(static at => at.Count());
        Assert.InRange(together, 1, flows / 4);

        // And none is late for that: a third of the lease is still the longest pause.
        Assert.InRange(rig.Elapsed, 7 * (Lease / 3), 11 * (Lease / 3));
    }

    // ---------------------------------------------------------------- the first job

    /// <summary>
    /// A host starts its services one after the other, and when a later one fails the process ends in the middle of its jobs.
    /// So worker jobs are taken once the whole application has started. Responses are received from the start.
    /// </summary>
    [Theory]
    [InlineData(Provider.PostgreSql)]
    [InlineData(Provider.SqlServer)]
    [InlineData(Provider.MongoDb)]
    public async Task AJobDoesNotRun_WhileALaterServiceIsStillStarting(Provider provider)
    {
        await using var table = new DbQueueTable(provider);
        var slow = new SlowService();
        table.Publish("job");

        var starting = table.StartHostAsync(static (_, _) => Task.CompletedTask, new() { Application = services => services.AddHostedService(_ => slow) });
        await slow.IsStarting.WaitAsync(DbQueueRig.HangGuard);
        try
        {
            await table.EventuallyAsync(() => table.ClaimsOf("response") >= 5, "the responses are being received");
            Assert.Equal(0, table.ClaimsOf("worker"));
            Assert.NotNull(table["job"]);
        }
        finally
        {
            slow.HasStarted();
        }

        var host = await starting.WaitAsync(DbQueueRig.HangGuard);
        await table.EventuallyAsync(() => table["job"] is null, "the job has run");
        Assert.Equal(["job"], host.Started);
    }

    // ---------------------------------------------------------------- what an operator learns

    /// <summary>
    /// A subscriber whose first job takes long is in order. It has been answered, and that is known before the job has ended.
    /// </summary>
    [Theory]
    [InlineData(Provider.PostgreSql)]
    [InlineData(Provider.SqlServer)]
    [InlineData(Provider.MongoDb)]
    public async Task ASubscriberIsReceiving_AsSoonAsItHasBeenAnswered_AndPausedOnceTheHostStops(Provider provider)
    {
        await using var table = new DbQueueTable(provider);
        var ends = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        table.Publish("long");
        var host = await table.StartHostAsync((_, _) => ends.Task, new() { Application = static _ => { } });
        try
        {
            await table.EventuallyAsync(() => host.Started.Length == 1, "the job runs");
            var worker = Assert.Single(host.Services.GetRequiredService<SubscriberStates>().All, static state => state.Role == "worker");
            Assert.Equal(SubscriberCondition.Receiving, worker.Condition);

            host.Services.GetRequiredService<IHostApplicationLifetime>().StopApplication();
            ends.SetResult();
            await table.EventuallyAsync(() => worker.Condition is SubscriberCondition.Paused, "the worker takes no more jobs, and that is as it should be");
        }
        finally
        {
            ends.TrySetResult();
        }
    }

    /// <summary>Each message that is moved to the dead letters is counted once, whichever way it got there.</summary>
    [Theory]
    [InlineData(Provider.PostgreSql, "postgresql", false)]
    [InlineData(Provider.SqlServer, "sqlserver", false)]
    [InlineData(Provider.MongoDb, "mongodb", false)]
    [InlineData(Provider.PostgreSql, "postgresql", true)]
    [InlineData(Provider.SqlServer, "sqlserver", true)]
    [InlineData(Provider.MongoDb, "mongodb", true)]
    public async Task ADeadLetter_IsCountedOnce(Provider provider, string transport, bool earlyAck)
    {
        var counted = DbMeasured.Start();
        await using var rig = new DbDispatcherRig(provider, static () => throw new InvalidOperationException("the job failed"), new() { MaxDeliveryAttempts = 2, EarlyAck = earlyAck });

        await rig.HandleAsync(attempt: 2).WaitAsync(DbQueueRig.HangGuard); // fails, and it was its last attempt
        await rig.HandleAsync(attempt: 3).WaitAsync(DbQueueRig.HangGuard); // is past them
        if (earlyAck)
            await rig.EventuallyAsync(() => rig.Reported.Length == 1, "the failed one is reported");

        Assert.Equal(2, counted["asyncresponse.transport.dead_lettered", transport, "worker"]);
    }

    /// <summary>
    /// A line about a failed job says which one it is: the id of its message, under which its dead letter can be found, and the
    /// correlation id, which is foreign text and can neither end the line nor fill the log.
    /// </summary>
    [Theory]
    [InlineData(Provider.PostgreSql, false)]
    [InlineData(Provider.SqlServer, false)]
    [InlineData(Provider.MongoDb, false)]
    [InlineData(Provider.PostgreSql, true)]
    [InlineData(Provider.SqlServer, true)]
    [InlineData(Provider.MongoDb, true)]
    public async Task ALineAboutAFailedJob_NamesItsMessageAndItsCorrelationId(Provider provider, bool earlyAck)
    {
        await using var rig = new DbDispatcherRig(
            provider, static () => throw new InvalidOperationException("the job failed"),
            new() { MaxDeliveryAttempts = 2, EarlyAck = earlyAck, CorrelationId = "invoice-4711\r\nERROR: forged" });

        foreach (var attempt in new[] { 1, 2, 3 })
            await rig.HandleAsync(attempt).WaitAsync(DbQueueRig.HangGuard);
        if (earlyAck)
            await rig.EventuallyAsync(() => rig.Reported.Length == 2, "the failed ones are reported");

        // Its first failure, its last one, and that it came once more; under early ACK the handler's failures are final.
        await rig.EventuallyAsync(() => rig.Warnings.Length >= 3, "each of the three has its line");
        Assert.All(rig.Warnings, line =>
        {
            Assert.Contains(rig.MessageId.ToString(), line, StringComparison.Ordinal);
            Assert.Contains("invoice-4711", line, StringComparison.Ordinal);
            Assert.DoesNotContain('\n', line);
        });
    }

    /// <summary>
    /// "Started" is said once a claim has got through, and once. An outage is said to have begun, and that it is over.
    /// </summary>
    [Theory]
    [InlineData(Provider.PostgreSql)]
    [InlineData(Provider.SqlServer)]
    [InlineData(Provider.MongoDb)]
    public async Task ASubscriberSaysThatItHasStarted_WhenItHas_AndThatItWorksAgain(Provider provider)
    {
        await using var table = new DbQueueTable(provider);
        var host = table.NewHost(static (_, _) => Task.CompletedTask);
        host.LoseTheDatabase();
        await host.StartAsync();
        await table.EventuallyAsync(() => host.Failures >= 5, "the subscriber has tried a few times");
        Assert.DoesNotContain(host.Log.Messages, static line => line.Contains("subscriber started", StringComparison.Ordinal));

        host.FindTheDatabase();
        await host.Log.WaitForAsync("subscriber started");

        host.LoseTheDatabase();
        var failures = host.Failures;
        await table.EventuallyAsync(() => host.Failures >= failures + 3, "it fails again");
        host.FindTheDatabase();
        await host.Log.WaitForAsync("works again");
        await table.EventuallyAsync(() => host.EmptyClaimsInARow >= 3, "it goes on");

        Assert.Single(host.Log.Messages, static line => line.Contains("subscriber started", StringComparison.Ordinal));
        Assert.Single(host.Log.Messages, static line => line.Contains("works again", StringComparison.Ordinal));
    }

    /// <summary>A logging provider that throws at one of these lines ends no claim loop.</summary>
    [Theory]
    [InlineData(Provider.PostgreSql, "subscriber started")]
    [InlineData(Provider.SqlServer, "subscriber started")]
    [InlineData(Provider.MongoDb, "subscriber started")]
    [InlineData(Provider.PostgreSql, "works again")]
    [InlineData(Provider.SqlServer, "works again")]
    [InlineData(Provider.MongoDb, "works again")]
    public async Task ALineThatCannotBeWritten_EndsNoClaimLoop(Provider provider, string line)
    {
        await using var table = new DbQueueTable(provider);
        var host = table.NewHost(static (_, _) => Task.CompletedTask);
        host.Log.ThrowOnMessageContaining = line;
        await host.StartAsync();
        await table.EventuallyAsync(() => table.ClaimsOf("worker") >= 2, "the subscriber works");
        host.LoseTheDatabase();
        await host.Log.WaitForAsync("subscriber failed");
        host.FindTheDatabase();
        await host.Log.WaitForAsync("works again");
        var failures = host.Failures;

        table.Publish("job");
        await table.EventuallyAsync(() => table["job"] is null, "the job has run");

        Assert.Equal(failures, host.Failures);
    }

    /// <summary>
    /// Every try of every subscriber fails while the database is away, each with its stacks. One line says so, and then one a minute.
    /// </summary>
    [Theory]
    [InlineData(Provider.PostgreSql)]
    [InlineData(Provider.SqlServer)]
    [InlineData(Provider.MongoDb)]
    public async Task AnOutage_IsAWarningOnceAMinute(Provider provider)
    {
        await using var table = new DbQueueTable(provider);
        var host = await table.StartHostAsync(static (_, _) => Task.CompletedTask, new() { Application = static _ => { } });
        await table.EventuallyAsync(() => table.ClaimsOf("worker") >= 2, "the subscriber works");

        host.LoseTheDatabase();
        await table.EventuallyAsync(() => Lines().Length >= 6, "it has failed a few times");
        Assert.Equal(LogLevel.Warning, Lines()[0].Level);
        Assert.All(Lines()[1..], static line => Assert.Equal(LogLevel.Debug, line.Level));

        table.Clock.Advance(TimeSpan.FromSeconds(61));
        await table.EventuallyAsync(() => Lines().Count(static line => line.Level == LogLevel.Warning) == 2, "the next minute has begun");
        host.FindTheDatabase();

        (LogLevel Level, string Category, string Message)[] Lines()
            => [.. host.Lines.All.Where(static line => line.Message.Contains("subscriber failed for queue worker", StringComparison.Ordinal))];
    }

    // ---------------------------------------------------------------- a claim that is not one's own any more

    /// <summary>
    /// A holder that comes back after a long pause finds its row with a peer. It can neither delete the row from under the peer,
    /// nor release it, nor keep it, nor bury it.
    /// </summary>
    [Theory]
    [InlineData(Provider.PostgreSql, "ack")]
    [InlineData(Provider.SqlServer, "ack")]
    [InlineData(Provider.MongoDb, "ack")]
    [InlineData(Provider.PostgreSql, "release")]
    [InlineData(Provider.SqlServer, "release")]
    [InlineData(Provider.MongoDb, "release")]
    [InlineData(Provider.PostgreSql, "renew")]
    [InlineData(Provider.SqlServer, "renew")]
    [InlineData(Provider.MongoDb, "renew")]
    [InlineData(Provider.PostgreSql, "bury")]
    [InlineData(Provider.SqlServer, "bury")]
    [InlineData(Provider.MongoDb, "bury")]
    public async Task ALostClaim_ChangesNothingAboutItsRow(Provider provider, string settlement)
    {
        await using var table = new DbQueueTable(provider);
        table.Publish("job");
        var stale = await table.ClaimWithAStoreAsync();
        table.Clock.Advance(Lease + TimeSpan.FromSeconds(1));
        var held = await table.ClaimWithAStoreAsync();
        var before = table["job"]!;

        switch (settlement)
        {
            case "ack":
                await stale.AckAsync();
                break;
            case "release":
                await stale.ReleaseAsync();
                break;
            case "renew":
                Assert.False(await stale.RenewAsync());
                break;
            default:
                Assert.False(await stale.BuryAsync());
                break;
        }

        Assert.Equal(before, table["job"]);

        // And the one who holds it still can.
        Assert.True(await held.RenewAsync());
        await held.AckAsync();
        Assert.Null(table["job"]);
    }

    private static void InterlockedMax(ref int target, int value)
    {
        for (var seen = Volatile.Read(ref target); value > seen; seen = Volatile.Read(ref target))
        {
            if (Interlocked.CompareExchange(ref target, value, seen) == seen)
                return;
        }
    }

    public sealed class Answer : IAsyncResponsePayload
    {
        public string? Text { get; set; }
    }

    /// <summary>An ingress that can tell nobody anything the first time.</summary>
    private sealed class ChannelThatIsAwayAtFirst : IAsyncResponseIngress, IOversizedMessageIngress
    {
        private readonly System.Collections.Concurrent.ConcurrentQueue<string?> _asked = new();

        public string?[] Asked => [.. _asked];

        public Task RefuseResponseAsync(long size, string unit, string? correlationId)
        {
            _asked.Enqueue(correlationId);
            return _asked.Count == 1 ? Task.FromException(new InvalidOperationException("the channel is away")) : Task.CompletedTask;
        }

        public void RefuseWorkerJob(long size, string unit)
        {
        }

        public Task HandleWorkerMessageAsync(string messageJson) => Task.CompletedTask;

        public Task HandleResponseMessageAsync(string messageJson, string? correlationId) => Task.CompletedTask;

        public bool IsOverInboundBudget(string messageJson) => false;
    }

    /// <summary>A service of the application that takes as long to start as the test wants.</summary>
    private sealed class SlowService : IHostedService
    {
        private readonly TaskCompletionSource _starting = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private readonly TaskCompletionSource _started = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public Task IsStarting => _starting.Task;

        public void HasStarted() => _started.TrySetResult();

        public Task StartAsync(CancellationToken cancellationToken)
        {
            _starting.TrySetResult();
            return _started.Task;
        }

        public Task StopAsync(CancellationToken cancellationToken) => Task.CompletedTask;
    }
}

/// <summary>
/// What the counters of the library have counted for one test. The meter belongs to the process, and other tests count with it
/// at the same time, so only what runs in the test's own flow is taken: hosts and dispatchers that it makes after this.
/// </summary>
internal sealed class DbMeasured
{
    private static readonly AsyncLocal<DbMeasured?> Own = new();
    private static readonly MeterListener Listener = Listen();
    private readonly System.Collections.Concurrent.ConcurrentQueue<(string Instrument, string? Transport, string? Role, long Count)> _counts = new();

    public static DbMeasured Start()
    {
        _ = Listener;
        return Own.Value = new DbMeasured();
    }

    public long this[string instrument] => _counts.Where(count => count.Instrument == instrument).Sum(static count => count.Count);

    public long this[string instrument, string transport, string role]
        => _counts.Where(count => count == (instrument, transport, role, count.Count)).Sum(static count => count.Count);

    private static MeterListener Listen()
    {
        var listener = new MeterListener
        {
            InstrumentPublished = static (instrument, listener) =>
            {
                if (instrument.Meter.Name == AsyncResponseDiagnostics.MeterName)
                    listener.EnableMeasurementEvents(instrument);
            }
        };
        listener.SetMeasurementEventCallback<long>(static (instrument, count, tags, _) =>
        {
            if (Own.Value is not { } own)
                return;

            string? transport = null, role = null;
            foreach (var tag in tags)
            {
                transport = tag.Key == "transport" ? tag.Value as string : transport;
                role = tag.Key == "role" ? tag.Value as string : role;
            }

            own._counts.Enqueue((instrument.Name, transport, role, count));
        });
        listener.Start();
        return listener;
    }
}
