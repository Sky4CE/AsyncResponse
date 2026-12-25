using AsyncResponse.Testing;
using AsyncResponse.Transports.MongoDB;
using AsyncResponse.Transports.PostgreSQL;
using AsyncResponse.Transports.SqlServer;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using MongoDB.Bson;
using MongoDB.Bson.IO;
using MongoDB.Bson.Serialization;
using MongoDB.Driver;
using MongoDB.Driver.Core.Clusters;
using MongoDB.Driver.Core.Servers;
using Moq;
using Npgsql;
using System.Buffers.Binary;
using System.Collections.Concurrent;
using System.Globalization;
using System.Net;
using System.Text.RegularExpressions;
using Xunit;
using PgServer = AsyncResponse.Tests.DbChannelCoverageGapPostgresServer;
using Provider = AsyncResponse.Tests.Round68DbTransportTests.Provider;
using TdsServer = AsyncResponse.Tests.DbChannelCoverageGapSqlServer;

namespace AsyncResponse.Tests;

/// <summary>
/// The rows of the jobs that hosts have in hand: how often a job counts as attempted while many flows wait beside the
/// one that runs, what a host claims after an outage, and what becomes of a claim that nobody waits for any more.
/// Whole subscribers of all three providers work on one table here, and some of their hosts are killed.
/// </summary>
public sealed class Round70DbTransportHoldTests
{
    private const int MaxDeliveryAttempts = 5; // the default
    private static readonly TimeSpan Lease = TimeSpan.FromSeconds(30);

    // ---------------------------------------------------------------- attempts

    /// <summary>
    /// Many flows wait beside the one job that runs, and that job kills the process every time. It reaches its limit
    /// and is buried. The flows have never failed, so they lose nothing by it, not even those that began to wait only
    /// just before it ran.
    /// </summary>
    [Theory]
    [InlineData(Provider.PostgreSql)]
    [InlineData(Provider.SqlServer)]
    [InlineData(Provider.MongoDb)]
    public async Task AJobThatKillsItsHost_DoesNotUseUpTheAttemptsOfTheFlowsThatWait(Provider provider)
    {
        await using var table = new DbQueueTable(provider);
        foreach (var name in new[] { "flow 1", "flow 2", "flow 3", "killer" })
            table.Publish(name);

        for (var kill = 1; kill <= MaxDeliveryAttempts; kill++)
        {
            var host = await table.StartHostAsync(WaitOrKillAsync);
            await table.EventuallyAsync(() => host.IsDead, $"the job has killed host {kill}");
            table.Clock.Advance(Lease + TimeSpan.FromSeconds(1));
        }

        var last = await table.StartHostAsync(WaitOrKillAsync);
        await table.EventuallyAsync(() => table.Buried.Length > 0 && last.Started.Length + table.Buried.Length == 4, "every row has been claimed by the last host");

        Assert.Equal(["killer"], table.Buried);
        Assert.Equal(["flow 1", "flow 2", "flow 3"], last.Started.Order());

        static async Task WaitOrKillAsync(DbQueueTable.Host host, string name)
        {
            if (name == "killer")
                host.Kill();
            else
                DeliverySlot.Current!.Leave();
            await host.Over;
        }
    }

    /// <summary>
    /// But a flow whose own code kills the process does reach its limit, although each of its deliveries begins with a
    /// wait: the first one for an answer, the later ones for the lease of the host that it has killed. While it waits
    /// the row does not count it, and by the time its code goes on the row does again.
    /// </summary>
    [Theory]
    [InlineData(Provider.PostgreSql)]
    [InlineData(Provider.SqlServer)]
    [InlineData(Provider.MongoDb)]
    public async Task AFlowThatKillsItsHostAfterItsWait_ReachesItsLimit(Provider provider)
    {
        await using var table = new DbQueueTable(provider);
        table.Publish("flow");

        for (var kill = 1; kill <= MaxDeliveryAttempts; kill++)
        {
            var waited = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var whenItWentOn = 0;
            var host = await table.StartHostAsync(async (host, _) =>
            {
                var slot = DeliverySlot.Current!;
                slot.Leave();
                await waited.Task;
                await slot.ReturnAsync(CancellationToken.None);
                whenItWentOn = table["flow"]!.Attempts;
                host.Kill();
                await host.Over;
            });

            await table.EventuallyAsync(() => host.Started.Length == 1, "the flow has begun to wait");
            await table.PassUntilAsync(() => table["flow"]!.Attempts == kill - 1, "the row no longer counts this delivery");
            table.Clock.Advance(TimeSpan.FromSeconds(15)); // past a renewal of the lease
            waited.SetResult();
            await table.EventuallyAsync(() => host.IsDead, $"the flow has killed host {kill}");
            Assert.Equal(kill, whenItWentOn);
            table.Clock.Advance(Lease + TimeSpan.FromSeconds(1));
        }

        var last = await table.StartHostAsync(static (host, _) => host.Over);
        await table.EventuallyAsync(() => table.Buried.Length + last.Started.Length > 0, "the last host has claimed the flow");
        Assert.Equal(["flow"], table.Buried);
        Assert.Empty(last.Started);
    }

    /// <summary>
    /// Four hosts have died while a flow waited. When its own code fails for the first time, that is its first failure,
    /// and it is tried again.
    /// </summary>
    [Theory]
    [InlineData(Provider.PostgreSql)]
    [InlineData(Provider.SqlServer)]
    [InlineData(Provider.MongoDb)]
    public async Task AFlowWhoseHostsDiedWhileItWaited_HasAllItsAttemptsLeft(Provider provider)
    {
        await using var table = new DbQueueTable(provider);
        table.Publish("flow");
        for (var kill = 1; kill < MaxDeliveryAttempts; kill++)
        {
            var host = await table.StartHostAsync(static (host, _) =>
            {
                DeliverySlot.Current!.Leave();
                return host.Over;
            });
            await table.EventuallyAsync(() => host.Started.Length == 1, "the flow has begun to wait");
            await table.PassUntilAsync(() => table["flow"]!.Attempts == 0, "the row no longer counts this delivery");
            host.Kill();
            table.Clock.Advance(Lease + TimeSpan.FromSeconds(1));
        }

        await table.StartHostAsync(static async (_, _) =>
        {
            var slot = DeliverySlot.Current!;
            slot.Leave();
            await slot.ReturnAsync(CancellationToken.None);
            throw new InvalidOperationException("the flow's own failure");
        });
        await table.EventuallyAsync(() => table.Buried.Length > 0 || table.Events.Contains("release flow after 00:00:05"), "the failure has been settled");

        Assert.Empty(table.Buried);
        Assert.Equal(1, table["flow"]!.Attempts);
    }

    /// <summary>
    /// What a waiting run ends with is a failed attempt, except for two things that are not the run's doing: the lease of
    /// the run was lost while it waited, as in an outage of the flow store, and the run is alive under this very job.
    /// </summary>
    [Theory]
    [InlineData(Provider.PostgreSql, "lease lost", false)]
    [InlineData(Provider.SqlServer, "lease lost", false)]
    [InlineData(Provider.MongoDb, "lease lost", false)]
    [InlineData(Provider.PostgreSql, "alive under this job", false)]
    [InlineData(Provider.PostgreSql, "no proof of a holder", true)]
    [InlineData(Provider.PostgreSql, "anything else", true)]
    public async Task WhatAWaitingRunEndsWith_CountsUnlessItIsNotTheRunsDoing(Provider provider, string how, bool counts)
    {
        await using var table = new DbQueueTable(provider);
        table.Publish("flow");
        await table.StartHostAsync(
            (_, _) =>
            {
                DeliverySlot.Current!.Leave();
                throw how switch
                {
                    "lease lost" => new DurableFlowLeaseLostException("flow", "the store was away"),
                    "alive under this job" => new DurableFlowLeaseContendedException("flow", "it runs") { IsHeldByOwnJob = true },
                    "no proof of a holder" => new DurableFlowLeaseContendedException("flow", "the lease stayed held"),
                    _ => new InvalidOperationException("the wait failed")
                };
            },
            new() { MaxDeliveryAttempts = 1 });

        await table.EventuallyAsync(() => table.Buried.Length > 0 || table.Events.Any(static entry => entry.StartsWith("release", StringComparison.Ordinal)), "the delivery has been settled");

        Assert.Equal(counts ? ["flow"] : [], table.Buried);
        if (!counts)
            Assert.Equal(0, table["flow"]!.Attempts);
    }

    /// <summary>
    /// With several places the job that kills the process may run already when a flow begins to wait. So the flow's row says
    /// so at once then, and not only after a second.
    /// </summary>
    [Theory]
    [InlineData(Provider.PostgreSql)]
    [InlineData(Provider.SqlServer)]
    [InlineData(Provider.MongoDb)]
    public async Task AFlowThatBeginsToWaitBesideARunningJob_IsTakenOutAtOnce(Provider provider)
    {
        await using var table = new DbQueueTable(provider);
        var jobRuns = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        table.Publish("job");
        table.Publish("flow");
        await table.StartHostAsync(
            async (host, name) =>
            {
                if (name == "job")
                    jobRuns.SetResult();
                await jobRuns.Task;
                if (name == "flow")
                    DeliverySlot.Current!.Leave();
                await host.Over;
            },
            new() { MaxConcurrency = 2 });

        await table.EventuallyAsync(() => table.Events.Contains("renew flow #0"), "the row no longer counts the flow's delivery");
        Assert.Equal(1, table["job"]!.Attempts);
    }

    /// <summary>A wait that is over within a second costs no statement, as long as no other code runs beside it.</summary>
    [Theory]
    [InlineData(Provider.PostgreSql)]
    [InlineData(Provider.SqlServer)]
    [InlineData(Provider.MongoDb)]
    public async Task AShortWait_CostsNoStatement(Provider provider)
    {
        await using var table = new DbQueueTable(provider);
        table.Publish("flow");
        await table.StartHostAsync(async (_, _) =>
        {
            var slot = DeliverySlot.Current!;
            for (var wait = 0; wait < 3; wait++)
            {
                slot.Leave();
                table.Clock.Advance(TimeSpan.FromMilliseconds(900));
                await Task.Delay(20); // for a statement to arrive that should not have been sent
                await slot.ReturnAsync(CancellationToken.None);
            }
        });

        await table.EventuallyAsync(() => table["flow"] is null, "the flow has ended");
        Assert.Equal(["claim flow #1", "ack flow"], table.Events);
    }

    /// <summary>
    /// A delivery that a stopping host hands back before it has started was no attempt either.
    /// </summary>
    [Theory]
    [InlineData(Provider.PostgreSql)]
    [InlineData(Provider.SqlServer)]
    [InlineData(Provider.MongoDb)]
    public async Task ADeliveryThatWasNeverStarted_CostsNoAttempt(Provider provider)
    {
        await using var table = new DbQueueTable(provider);
        table.Publish("first", correlationId: "wait");
        table.Publish("second", correlationId: "wait");
        var host = await table.StartHostAsync(static (host, _) => host.Over, new() { Responses = true });
        await table.EventuallyAsync(() => table["second"]!.LockId is not null && host.Started.Length == 1, "the second response waits behind the first");

        var stopping = host.StopAsync();

        await table.EventuallyAsync(() => table.Events.Contains("release second after 00:00:00"), "the second one has gone back");
        host.LetGo();
        await stopping.WaitAsync(DbQueueRig.HangGuard);

        // A claim that was on its way at the stop may have taken it once more, and gives it back as well.
        await table.EventuallyAsync(() => table["second"]!.LockId is null, "nobody holds the second one");
        Assert.Equal(0, table["second"]!.Attempts);
    }

    // ---------------------------------------------------------------- the claim's way

    /// <summary>
    /// The rows of waiting flows would be the first that every claim looks at, all of them, for as long as they wait.
    /// So a waiting flow's renewal moves its row to the end of its lease in the order of the claim, where it belongs if
    /// its host dies. A job that runs keeps its place in that order, and its renewals leave the index alone.
    /// </summary>
    [Theory]
    [InlineData(Provider.PostgreSql)]
    [InlineData(Provider.SqlServer)]
    [InlineData(Provider.MongoDb)]
    public async Task TheRowOfAWaitingFlow_IsNotInTheWayOfTheClaims(Provider provider)
    {
        await using var table = new DbQueueTable(provider);
        table.Publish("flow");
        table.Publish("job");
        var published = table.Clock.GetUtcNow();
        var host = await table.StartHostAsync(static (host, name) =>
        {
            if (name == "flow")
                DeliverySlot.Current!.Leave();
            return host.Over;
        });

        await table.EventuallyAsync(() => host.Started.Length == 2, "the job runs beside the waiting flow");
        Assert.Equal(table.Clock.GetUtcNow() + Lease, table["flow"]!.AvailableAt);
        foreach (var renewal in new[] { "renew job #1", "renew flow #0" })
        {
            for (var beat = 0; table.Events.Count(entry => entry == renewal) < 3; beat++)
            {
                Assert.InRange(beat, 0, 100); // on a slow machine a renewal takes some beats of this clock
                await table.PassAsync(Lease / 3);
                var (flow, job) = (table["flow"]!, table["job"]!);
                Assert.Equal(flow.LockedUntil, flow.AvailableAt);
                Assert.Equal(published, job.AvailableAt);
            }
        }
    }

    // ---------------------------------------------------------------- after an outage

    /// <summary>
    /// The database was away for longer than a lease, and the claims are back before the renewals. The host does not
    /// claim what it has in hand: a waiting flow, a job that runs, or one that is finished and whose ACK is still on its
    /// way.
    /// </summary>
    [Theory]
    [InlineData(Provider.PostgreSql, "waits")]
    [InlineData(Provider.SqlServer, "waits")]
    [InlineData(Provider.MongoDb, "waits")]
    [InlineData(Provider.PostgreSql, "runs")]
    [InlineData(Provider.SqlServer, "runs")]
    [InlineData(Provider.MongoDb, "runs")]
    [InlineData(Provider.PostgreSql, "is finished")]
    [InlineData(Provider.SqlServer, "is finished")]
    [InlineData(Provider.MongoDb, "is finished")]
    public async Task AfterAnOutage_AHostDoesNotClaimWhatItHasInHand(Provider provider, string inHand)
    {
        await using var table = new DbQueueTable(provider);
        table.Publish("old");
        var finished = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var host = await table.StartHostAsync(
            (host, name) =>
            {
                if (name == "old" && inHand == "waits")
                    DeliverySlot.Current!.Leave();
                return name == "new" ? Task.CompletedTask : Task.WhenAny(finished.Task, host.Over);
            },
            new() { MaxConcurrency = 2 });
        await table.EventuallyAsync(() => host.Started.Length == 1, "the job is in hand");

        host.LoseTheDatabase();
        await table.PassAsync(TimeSpan.FromSeconds(9));
        if (inHand == "is finished")
            finished.SetResult();
        await table.PassAsync(TimeSpan.FromSeconds(27)); // the lease is over
        table.Publish("new");
        host.FindTheDatabase();

        await table.EventuallyAsync(() => host.Started.Contains("new"), "the host claims again");
        await table.EventuallyAsync(() => host.EmptyClaimsInARow >= 3, "nothing more is due for it");
        Assert.Equal(["old", "new"], host.Started);

        // And then the row is held again, or gone. In small steps: on a busy machine a renewal is still on its way when the
        // clock has gone past its limit, and then its next try is due only after the last step.
        await table.PassUntilAsync(
            () => inHand == "is finished" ? table["old"] is null : table["old"]!.LockedUntil > table.Clock.GetUtcNow(), "the row is held, or gone");
        Assert.Equal(["old", "new"], host.Started);
    }

    /// <summary>
    /// A claim that begins with the outage has to wait for a connection, or for a new primary, and by the time it gets
    /// there leases have ended. When it began none of them was in doubt. It leaves the host's own rows alone all the same.
    /// </summary>
    [Theory]
    [InlineData(Provider.PostgreSql)]
    [InlineData(Provider.SqlServer)]
    [InlineData(Provider.MongoDb)]
    public async Task AClaimThatAnOutageHasHeldUp_LeavesOutWhatTheHostHasInHandByThen(Provider provider)
    {
        await using var table = new DbQueueTable(provider);
        table.Publish("old");
        var host = await table.StartHostAsync(static (host, _) =>
        {
            DeliverySlot.Current!.Leave();
            return host.Over;
        });
        await table.EventuallyAsync(() => host.Started.Length == 1, "the job is in hand");

        // None of its renewals gets through in time. That of a claim which took the row a second time would.
        table.RefusesRenewal = _ => table["old"]!.Attempts == 1;
        var connects = await host.HoldTheNextConnectionAsync();
        table.Clock.Advance(Lease + TimeSpan.FromSeconds(3));
        table.Publish("new");
        connects.SetResult();

        await table.EventuallyAsync(() => host.Started.Length >= 2, "the claim has got through");
        Assert.Equal(["old", "new"], host.Started);
    }

    /// <summary>
    /// But a row that a peer has had in between is not this host's any more. As soon as a renewal shows that, it may be
    /// claimed like any other.
    /// </summary>
    [Theory]
    [InlineData(Provider.PostgreSql)]
    [InlineData(Provider.SqlServer)]
    [InlineData(Provider.MongoDb)]
    public async Task ARowThatAPeerHasHadInBetween_IsClaimedLikeAnyOther(Provider provider)
    {
        await using var table = new DbQueueTable(provider);
        table.Publish("flow");
        var host = await table.StartHostAsync(static (host, _) =>
        {
            DeliverySlot.Current!.Leave();
            return host.Over;
        });
        await table.EventuallyAsync(() => host.Started.Length == 1, "the flow is in hand");

        host.LoseTheDatabase();
        await table.PassAsync(TimeSpan.FromSeconds(40));
        await table.PassUntilAsync(() => table["flow"]!.LockedUntil <= table.Clock.GetUtcNow(), "the lease is over");
        table.LetAPeerHave("flow");
        host.FindTheDatabase();

        await table.PassUntilAsync(() => host.Started.Length == 2, "the row that came back is claimed");
    }

    /// <summary>
    /// The renewals of all deliveries in hand fail together in an outage, and each tries again after a pause of its own.
    /// The first statement that gets through, a claim or one of them, brings the others along before a peer claims their
    /// rows.
    /// </summary>
    [Theory]
    [InlineData(Provider.PostgreSql, true)]
    [InlineData(Provider.SqlServer, true)]
    [InlineData(Provider.MongoDb, true)]
    [InlineData(Provider.PostgreSql, false)]
    [InlineData(Provider.SqlServer, false)]
    [InlineData(Provider.MongoDb, false)]
    public async Task TheFirstStatementAfterAnOutage_BringsTheRenewalsAlong(Provider provider, bool isClaim)
    {
        await using var table = new DbQueueTable(provider);
        string[] jobs = ["flow 1", "flow 2", "flow 3", "flow 4", "flow 5", isClaim ? "flow 6" : "a job that keeps its place"];
        foreach (var name in jobs)
            table.Publish(name);
        var host = await table.StartHostAsync(static (host, name) =>
        {
            if (name.StartsWith("flow", StringComparison.Ordinal))
                DeliverySlot.Current!.Leave();
            return host.Over;
        });
        await table.EventuallyAsync(() => host.Started.Length == jobs.Length, "all of them are in hand");

        host.LoseTheDatabase();
        await table.PassAsync(TimeSpan.FromSeconds(40));
        host.FindTheDatabase();

        // The claims have their pauses by another clock. Without them, up to the first of the pauses that end now.
        while (!isClaim && table.Leased == 0)
        {
            table.Clock.AdvanceTo(table.Clock.NextTimerDueAt!.Value);
            await Task.Delay(20);
        }

        await table.EventuallyAsync(() => table.Leased == jobs.Length, "every lease has been renewed without waiting for its own pause");
        Assert.Equal(jobs, host.Started);
    }

    /// <summary>
    /// The claims get through all the time, and only the renewal of one row does not. It is sent at once one time, and
    /// keeps to its pauses after that, or every claim would bring a statement with it that fails.
    /// </summary>
    [Theory]
    [InlineData(Provider.PostgreSql)]
    [InlineData(Provider.SqlServer)]
    [InlineData(Provider.MongoDb)]
    public async Task ARenewalThatKeepsFailing_KeepsToItsPauses_AlthoughTheClaimsGetThrough(Provider provider)
    {
        await using var table = new DbQueueTable(provider);
        table.RefusesRenewal = static _ => true;
        table.Publish("flow");
        var host = await table.StartHostAsync(static (host, _) =>
        {
            DeliverySlot.Current!.Leave();
            return host.Over;
        });
        await table.EventuallyAsync(() => host.Started.Length == 1, "the flow is in hand");
        await table.PassAsync(TimeSpan.FromSeconds(20)); // more than half of a lease

        var (renewals, claims) = (table.Renewals, host.EmptyClaimsInARow);
        await table.EventuallyAsync(() => host.EmptyClaimsInARow >= claims + 20, "the host has claimed twenty times");

        // Those that were due already when the count was taken, but not one with every claim.
        Assert.InRange(table.Renewals - renewals, 0, 5);
        Assert.Equal(["flow"], host.Started);
    }

    // ---------------------------------------------------------------- a claim that nobody waits for any more

    /// <summary>
    /// A stop ends the wait for the claim that is on its way, but the server carries it out all the same. The row goes
    /// back as soon as the answer is there: a peer has it at once, and not only when a lease ends that nobody uses.
    /// And a claim that ends like that is no failure, so no line speaks of one.
    /// </summary>
    [Theory]
    [InlineData(Provider.PostgreSql, true)]
    [InlineData(Provider.SqlServer, true)]
    [InlineData(Provider.MongoDb, true)]
    [InlineData(Provider.PostgreSql, false)]
    [InlineData(Provider.SqlServer, false)]
    [InlineData(Provider.MongoDb, false)]
    public async Task AClaimThatAStopNoLongerWaitsFor_GoesBackAtOnce(Provider provider, bool responses)
    {
        await using var table = new DbQueueTable(provider);
        var host = await table.StartHostAsync(static (_, _) => Task.CompletedTask, new() { Responses = responses });
        var answer = await host.HoldTheNextClaimAsync();
        table.Publish("late");

        await host.StopAsync().WaitAsync(DbQueueRig.HangGuard);
        Assert.Equal(0, host.Failures);
        answer.SetResult();

        await table.EventuallyAsync(() => table.Events.Contains("release late after 00:00:00"), "the row has gone back");
        Assert.Empty(host.Started);
        Assert.Equal(0, table["late"]!.Attempts);
        Assert.Equal(0, host.Failures);
    }

    /// <summary>
    /// The same for a claim that took a third of its lease and whose confirmation does not get through: the row is this
    /// host's, and nobody will start its job.
    /// </summary>
    [Theory]
    [InlineData(Provider.PostgreSql)]
    [InlineData(Provider.SqlServer)]
    [InlineData(Provider.MongoDb)]
    public async Task ALateClaimThatCannotBeConfirmed_GoesBackAtOnce(Provider provider)
    {
        await using var table = new DbQueueTable(provider);
        var refused = 0;
        table.OnClaim = name =>
        {
            if (name is not null && Interlocked.Increment(ref refused) == 1)
                table.Clock.Advance(TimeSpan.FromSeconds(12));
        };
        table.RefusesRenewal = number => number == 1;
        table.Publish("late");

        var host = await table.StartHostAsync(static (_, _) => Task.CompletedTask);

        await table.EventuallyAsync(() => table["late"] is null, "the job has run");
        Assert.Equal(["claim late #1", "release late after 00:00:00", "claim late #1", "ack late"], table.Events.Where(static entry => !entry.StartsWith("renew", StringComparison.Ordinal)));
        Assert.Equal(["late"], host.Started);
    }
}

/// <summary>
/// A provider's queue table, kept in memory by a clock of its own, and the hosts that work on it. Each host has the real
/// store and the real subscriber, and a scripted server between them and the table, so it can lose the database or its
/// life without the others noticing.
/// </summary>
internal sealed class DbQueueTable(Provider provider) : IAsyncDisposable
{
    private readonly object _gate = new();
    private readonly List<Row> _rows = [];
    private readonly ConcurrentQueue<string> _events = new();
    private readonly ConcurrentQueue<string> _buried = new();
    private readonly ConcurrentQueue<string> _payloadsSent = new();
    private readonly ConcurrentDictionary<string, string> _byPayload = new();
    private readonly ConcurrentDictionary<string, int> _claims = new();
    private readonly List<(string Queue, DateTimeOffset AvailableAt)> _finished = [];
    private readonly List<Host> _hosts = [];
    private int _published;
    private int _renewals;
    private int _finishedRowsRead;
    private int _frontLooks;

    internal sealed record Row(Guid Id, string Name, string Queue, string Payload, int Order)
    {
        public string Headers { get; init; } = "{}";

        /// <summary>PostgreSQL: the server cannot put a text of the row into the client's encoding, and refuses every statement that would.</summary>
        public bool CannotBeSent { get; init; }

        /// <summary>MongoDB: the payload was cut in the middle of a character, so it is no text.</summary>
        public bool IsCut { get; init; }

        /// <summary>MongoDB: what a foreign writer has put in the place of the payload.</summary>
        public BsonValue? PayloadAs { get; init; }

        /// <summary>MongoDB: the document is so large that a claim's fields do not fit into it: as it is, or even once it is emptied.</summary>
        public Room Room { get; init; }

        public int Attempts { get; set; }
        public Guid? LockId { get; set; }
        public DateTimeOffset? LockedUntil { get; set; }
        public DateTimeOffset AvailableAt { get; set; }
    }

    internal sealed record HostSettings
    {
        public bool Responses { get; init; }
        public int MaxConcurrency { get; init; } = 1;
        public int MaxDeliveryAttempts { get; init; } = 5;

        /// <summary>
        /// Runs the subscribers in a whole application: a real host with the container's own wiring and whatever this adds.
        /// Without it there is one subscriber, and nobody starts or stops around it.
        /// </summary>
        public Action<IServiceCollection>? Application { get; init; }

        /// <summary>In an application: the messages go to the library's ingress, and the handler of the test gets none.</summary>
        public bool WithTheLibrarysIngress { get; init; }

        /// <summary>In an application: <see cref="AsyncResponseOptions.MaxInboundMessageChars"/>.</summary>
        public int? MaxInboundMessageChars { get; init; } = 8 * 1024 * 1024;
    }

    /// <summary>The clock of the server and of every host.</summary>
    public VirtualTimeProvider Clock { get; } = new();

    /// <summary>Runs while the server works on a claim; gets the name of the job it takes, if any.</summary>
    public Action<string?> OnClaim { get; set; } = static _ => { };

    /// <summary>Whether a renewal, numbered from 1, is refused with an error that passes.</summary>
    public Func<int, bool> RefusesRenewal { get; set; } = static _ => false;

    internal enum Room
    {
        Enough,
        OnceEmptied,
        None
    }

    /// <summary>The error a claim is refused with: an SQLSTATE or the number of SQL Server; <c>null</c> to let it pass.</summary>
    public Func<string?> RefusesClaim { get; set; } = static () => null;

    /// <summary>What a claim that begins at the front of the queue takes longer than any other.</summary>
    public TimeSpan FrontTakes { get; set; }

    /// <summary>A claim that begins there takes longer than it may, and is ended for that.</summary>
    public bool FrontTakesTooLong { get; set; }

    /// <summary>How many claims have begun there.</summary>
    public int FrontLooks => Volatile.Read(ref _frontLooks);

    /// <summary>A claim has come that begins at the front.</summary>
    /// <returns>Whether it is ended.</returns>
    private bool LooksFromTheFront()
    {
        Interlocked.Increment(ref _frontLooks);
        var takes = FrontTakesTooLong ? DbQueueRig.HangGuard : FrontTakes;
        if (takes > TimeSpan.Zero)
            Clock.Advance(takes);
        return FrontTakesTooLong;
    }

    /// <summary>Other hosts have run jobs that this test does not follow, just now. Their rows are gone, and still in the index.</summary>
    public void PeersFinish(int jobs)
    {
        lock (_gate)
            _finished.AddRange(Enumerable.Repeat(("worker", Clock.GetUtcNow()), jobs));
    }

    /// <summary>MongoDB: the error a dead letter of the store is refused with, if it is.</summary>
    public Func<BsonDocument, Exception?> RefusesCopy { get; set; } = static _ => null;

    /// <summary>What was done to the rows, in order: "claim x #1", "renew x #0", "release x after 00:00:05", "ack x", "bury x".</summary>
    public string[] Events => [.. _events];

    /// <summary>How many renewals have arrived, refused ones included.</summary>
    public int Renewals => Volatile.Read(ref _renewals);

    /// <summary>The jobs in the dead-letter queue.</summary>
    public string[] Buried => [.. _buried];

    /// <summary>MongoDB: what the burials have written, each into its document or as one of its own.</summary>
    public ConcurrentQueue<BsonDocument> Copies { get; } = new();

    /// <summary>PostgreSQL and SQL Server: the headers that the burials have given their rows, as JSON.</summary>
    public ConcurrentQueue<string> BuriedHeaders { get; } = new();

    /// <summary>The jobs whose payload has left the server, once for each time.</summary>
    public string[] PayloadsSent => [.. _payloadsSent];

    /// <summary>
    /// How many rows of finished jobs the claims have had to pass over. They are gone for every statement, but as long as an
    /// old transaction is open they are still in the index, and a claim reads them on its way.
    /// </summary>
    public int FinishedRowsRead => Volatile.Read(ref _finishedRowsRead);

    /// <summary>How often a queue has been asked for its next row.</summary>
    public int ClaimsOf(string queue) => _claims.GetValueOrDefault(queue);

    /// <summary>How many rows have a lease that holds.</summary>
    public int Leased
    {
        get
        {
            lock (_gate)
                return _rows.Count(row => row.LockedUntil > Clock.GetUtcNow());
        }
    }

    /// <summary>A job's row as it is now, or <c>null</c> once it is gone.</summary>
    public Row? this[string name]
    {
        get
        {
            lock (_gate)
                return _rows.Find(row => row.Name == name) is { } found ? found with { } : null;
        }
    }

    public void Publish(string name, string correlationId = "") => Publish(name, correlationId, static row => row);

    /// <param name="name">What the test calls the job.</param>
    /// <param name="correlationId">Of a response; empty for a job.</param>
    /// <param name="as">Makes the row what the test needs it to be.</param>
    public void Publish(string name, string correlationId, Func<Row, Row> @as)
    {
        lock (_gate)
        {
            var payload = $$"""{"CorrelationId":"{{(correlationId.Length > 0 ? correlationId : name)}}","Name":"{{name}}"}""";
            var queue = correlationId.Length > 0 || _hosts.Exists(static host => host.Settings.Responses) ? "response" : "worker";
            var row = @as(new Row(Guid.NewGuid(), name, queue, payload, _published++) { AvailableAt = Clock.GetUtcNow() });
            _byPayload[row.Payload] = name;
            _rows.Add(row);
        }
    }

    /// <summary>Another host claims the job, and gives it back.</summary>
    public void LetAPeerHave(string name)
    {
        lock (_gate)
        {
            var row = _rows.Find(row => row.Name == name)!;
            Assert.True(row.LockedUntil <= Clock.GetUtcNow());
            (row.LockId, row.LockedUntil, row.AvailableAt) = (null, null, Clock.GetUtcNow());
        }
    }

    public async Task<Host> StartHostAsync(Func<Host, string, Task> handler, HostSettings? settings = null)
    {
        var host = NewHost(handler, settings);
        await host.StartAsync();
        return host;
    }

    public Host NewHost(Func<Host, string, Task> handler, HostSettings? settings = null)
    {
        var host = new Host(this, handler, settings ?? new HostSettings());
        _hosts.Add(host);
        return host;
    }

    /// <summary>Claims a job with a store of its own, without a subscriber, so that the test decides what becomes of the claim.</summary>
    public async Task<StoreClaim> ClaimWithAStoreAsync() => await NewHost(static (_, _) => Task.CompletedTask).ClaimAsync() ?? throw new InvalidOperationException("Nothing is due.");

    /// <summary>What the holder of a claim can do with it.</summary>
    internal sealed record StoreClaim(Func<Task> AckAsync, Func<Task> ReleaseAsync, Func<Task<bool>> RenewAsync, Func<Task<bool>> BuryAsync);

    /// <summary>Lets the time go by in small steps, so that what falls due in between is done in between.</summary>
    public async Task PassAsync(TimeSpan time)
    {
        var end = Clock.GetUtcNow() + time;
        while (Clock.GetUtcNow() < end)
        {
            var next = Clock.NextTimerDueAt is { } due && due < end ? due : end;
            Clock.AdvanceTo(next > Clock.GetUtcNow() ? next : Clock.GetUtcNow() + TimeSpan.FromMilliseconds(1));
            await Task.Delay(5);
        }
    }

    /// <summary>Like <see cref="EventuallyAsync"/>, for what takes some time by the clock of the table as well.</summary>
    public Task PassUntilAsync(Func<bool> condition, string what)
        => EventuallyAsync(
            () =>
            {
                if (condition())
                    return true;

                Clock.Advance(TimeSpan.FromMilliseconds(100));
                return false;
            },
            what);

    public async Task EventuallyAsync(Func<bool> condition, string what)
    {
        var deadline = DateTime.UtcNow + DbQueueRig.HangGuard;
        while (!condition())
        {
            Assert.True(
                DateTime.UtcNow < deadline,
                $"Not in time: {what}. Events: [{string.Join(", ", Events)}]. Started by the last host: [{string.Join(", ", _hosts.LastOrDefault()?.Started ?? [])}]. Its log: {string.Join(" | ", _hosts.LastOrDefault()?.Log.Entries.TakeLast(3).Select(static entry => $"{entry.Message} {entry.Exception}") ?? [])}");
            await Task.Delay(5);
        }
    }

    public async ValueTask DisposeAsync()
    {
        foreach (var host in _hosts)
            await host.DisposeAsync();
    }

    /// <param name="queue">Where to look.</param>
    /// <param name="lockId">The claim's name.</param>
    /// <param name="lease">How long it holds.</param>
    /// <param name="except">Rows to leave alone.</param>
    /// <param name="from">Where in the order of the claims to begin; the front without it.</param>
    /// <param name="mayTake">Whether the server can answer with this row; the claim takes nothing otherwise.</param>
    private Row? Claim(string queue, Guid lockId, TimeSpan lease, IReadOnlyCollection<Guid> except, DateTimeOffset? from, Func<Row, bool> mayTake)
    {
        Row? taken;
        _claims.AddOrUpdate(queue, 1, static (_, count) => count + 1);
        lock (_gate)
        {
            var now = Clock.GetUtcNow();
            var due = _rows
                .Where(row => row.Queue == queue && row.AvailableAt <= now && (from is null || row.AvailableAt >= from) && (row.LockedUntil is null || row.LockedUntil <= now) && !except.Contains(row.Id))
                .OrderBy(static row => row.AvailableAt).ThenBy(static row => row.Order).FirstOrDefault();
            var passed = _finished.Count(row => row.Queue == queue && (from is null || row.AvailableAt >= from) && row.AvailableAt <= (due?.AvailableAt ?? now));
            Interlocked.Add(ref _finishedRowsRead, passed);
            if (due is not null && !mayTake(due))
                return due with { };
            if (due is not null)
            {
                (due.Attempts, due.LockId, due.LockedUntil) = (due.Attempts + 1, lockId, now + lease);
                _events.Enqueue($"claim {due.Name} #{due.Attempts}");
            }

            taken = due is null ? null : due with { };
        }

        OnClaim(taken?.Name);
        return taken;
    }

    private Row? ById(Guid id)
    {
        lock (_gate)
            return _rows.Find(row => row.Id == id);
    }

    private Guid HeldBy(Guid lockId)
    {
        lock (_gate)
            return _rows.Find(row => row.LockId == lockId)?.Id ?? Guid.Empty;
    }

    private int Renew(Guid id, Guid? lockId, TimeSpan lease, int? attempts, bool movesInTheOrder)
        => Change(id, lockId, row =>
        {
            row.LockedUntil = Clock.GetUtcNow() + lease;
            row.Attempts = attempts ?? row.Attempts;
            if (movesInTheOrder)
                row.AvailableAt = row.LockedUntil.Value;
            _events.Enqueue($"renew {row.Name} #{row.Attempts}");
        });

    private int Release(Guid id, Guid? lockId, TimeSpan delay, int? attempts)
        => Change(id, lockId, row =>
        {
            (row.LockId, row.LockedUntil, row.AvailableAt, row.Attempts) = (null, null, Clock.GetUtcNow() + delay, attempts ?? row.Attempts);
            _events.Enqueue($"release {row.Name} after {delay}");
        });

    private int Remove(Guid id, Guid? lockId, bool buries)
        => Change(id, lockId, row =>
        {
            _rows.Remove(row);
            _finished.Add((row.Queue, row.AvailableAt));
            _events.Enqueue($"{(buries ? "bury" : "ack")} {row.Name}");
            if (buries)
                _buried.Enqueue(row.Name);
        });

    /// <param name="id">The row.</param>
    /// <param name="lockId">The claim that it has to belong to; <c>null</c> for a statement that does not ask.</param>
    /// <param name="change">What is done to it.</param>
    private int Change(Guid id, Guid? lockId, Action<Row> change)
    {
        lock (_gate)
        {
            if (_rows.Find(row => row.Id == id && (lockId is null || row.LockId == lockId)) is not { } row)
                return 0;
            change(row);
            return 1;
        }
    }

    internal sealed class Host : IAsyncDisposable
    {
        private readonly DbQueueTable _table;
        private readonly Func<Host, string, Task> _handler;
        private readonly ConcurrentQueue<string> _handled = new();
        private readonly List<Func<ValueTask>> _resources = [];
        private readonly TaskCompletionSource _over = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private readonly TaskCompletionSource _revived = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private readonly BackgroundService? _subscriber;
        private readonly IHost? _application;
        private Func<Task<StoreClaim?>> _claim = null!;
        private bool _started;
        private Action _dropIdleConnections = static () => { };
        private TaskCompletionSource? _connectionIsHeld;
        private TaskCompletionSource? _connects;
        private TaskCompletionSource? _claimIsHeld;
        private TaskCompletionSource? _answersTheClaim;
        private Action? _duringTheNextClaim;
        private Task? _stopped;
        private volatile bool _dead;
        private volatile bool _databaseIsAway;
        private int _emptyClaims;

        public Host(DbQueueTable table, Func<Host, string, Task> handler, HostSettings settings)
        {
            (_table, _handler, Settings) = (table, handler, settings);
            (_subscriber, _application) = table.Provider switch
            {
                Provider.PostgreSql => OnPostgreSql(),
                Provider.SqlServer => OnSqlServer(),
                _ => OnMongoDb()
            };
        }

        public HostSettings Settings { get; }

        /// <summary>The container of an application.</summary>
        public IServiceProvider Services => _application!.Services;

        public CollectingLogger Log { get; } = new();

        /// <summary>The lines of <see cref="Log"/> with their levels.</summary>
        public DbLeveledLog Lines { get; } = new();

        /// <summary>How often the subscriber has failed, by its log.</summary>
        public int Failures => Log.Messages.Count(static line => line.Contains("subscriber failed for queue", StringComparison.Ordinal));

        /// <summary>Claims the next job with the store alone.</summary>
        public Task<StoreClaim?> ClaimAsync() => _claim();

        /// <summary>The jobs whose handler has started, in order.</summary>
        public string[] Started => [.. _handled];

        /// <summary>Completes when the test is over: for a handler that has nothing more to do.</summary>
        public Task Over => _over.Task;

        public bool IsDead => _dead;

        /// <summary>How many claims in a row have found nothing up to now.</summary>
        public int EmptyClaimsInARow => Volatile.Read(ref _emptyClaims);

        public Task StartAsync()
        {
            _started = true;
            return _application is null ? _subscriber!.StartAsync(CancellationToken.None) : _application.StartAsync();
        }

        /// <summary>Ends the process: from now on the table hears nothing from this host.</summary>
        public void Kill() => _dead = true;

        /// <summary>From now on every statement of this host fails, until <see cref="FindTheDatabase"/>.</summary>
        public void LoseTheDatabase() => _databaseIsAway = true;

        public void FindTheDatabase()
        {
            Volatile.Write(ref _emptyClaims, 0);
            _databaseIsAway = false;
        }

        /// <summary>Ends the handlers that wait for <see cref="Over"/>.</summary>
        public void LetGo() => _over.TrySetResult();

        /// <summary>Waits until a claim is on its way, which the server carries out only when the result is set.</summary>
        public async Task<TaskCompletionSource> HoldTheNextClaimAsync()
        {
            var answers = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            _claimIsHeld = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            Volatile.Write(ref _answersTheClaim, answers);
            await _claimIsHeld.Task.WaitAsync(DbQueueRig.HangGuard);
            return answers;
        }

        /// <summary>
        /// Takes the connections away, as an outage does, and waits until somebody asks for a new one, which only connects when
        /// the result is set. That is the next claim, as long as the clock stands still. The outage begins while the server
        /// still answers the claim before it. At any other moment it might catch one between its look for a server and its
        /// statement, which is made by then.
        /// </summary>
        public async Task<TaskCompletionSource> HoldTheNextConnectionAsync()
        {
            var connects = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            _connectionIsHeld = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            Volatile.Write(ref _duringTheNextClaim, () =>
            {
                Volatile.Write(ref _connects, connects);
                _dropIdleConnections();
            });
            await _connectionIsHeld.Task.WaitAsync(DbQueueRig.HangGuard);
            return connects;
        }

        private async Task<bool> ConnectAsync()
        {
            if (Volatile.Read(ref _connects) is { } connects && _connectionIsHeld!.TrySetResult())
            {
                await connects.Task;
                Volatile.Write(ref _connects, null);
            }

            return true;
        }

        /// <summary>Stops the subscriber the way a host does.</summary>
        public Task StopAsync() => _stopped ??= StopCoreAsync();

        private async Task StopCoreAsync()
        {
            if (!_started)
                return;

            if (_application is not null)
            {
                await _application.StopAsync();
                return;
            }

            await _subscriber!.StopAsync(CancellationToken.None);
            await _subscriber.ExecuteTask!.ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
        }

        public async ValueTask DisposeAsync()
        {
            // A dead host is only buried now: its statements are answered, and find nothing.
            LetGo();
            _databaseIsAway = false;
            _connects?.TrySetResult();
            _answersTheClaim?.TrySetResult();
            _revived.TrySetResult();
            await StopAsync().WaitAsync(DbQueueRig.HangGuard);
            _subscriber?.Dispose();
            if (_application is IAsyncDisposable application)
                await application.DisposeAsync();
            foreach (var dispose in _resources)
                await dispose();
        }

        /// <summary>A real host around the provider's own registration, with the store as the test needs it.</summary>
        private (BackgroundService?, IHost?) Application(
            Action<IServiceCollection> database, Action<AsyncResponseRegistrationBuilder> transport, Action<IServiceProvider> prepare)
        {
            var builder = Microsoft.Extensions.Hosting.Host.CreateEmptyApplicationBuilder(settings: null);
            builder.Logging.AddProvider(Lines).AddProvider(new Collected(Log)).SetMinimumLevel(LogLevel.Trace);
            database(builder.Services);
            transport(builder.Services
                .AddAsyncResponse(options => options.MaxInboundMessageChars = Settings.MaxInboundMessageChars)
                .WithInMemoryChannel()
                .WithInMemoryDurableFlows());
            if (!Settings.WithTheLibrarysIngress)
                builder.Services.AddSingleton<IAsyncResponseIngress>(new Ingress(this));
            Settings.Application!(builder.Services);
            var application = builder.Build();
            prepare(application.Services);
            return (null, application);
        }

        private sealed class Collected(ILogger all) : ILoggerProvider
        {
            public ILogger CreateLogger(string categoryName) => all;

            public void Dispose()
            {
            }
        }

        /// <summary>Whether a statement reaches the table; otherwise the database is away.</summary>
        private async Task<bool> ArrivesAsync()
        {
            if (_dead)
                await _revived.Task;
            return !_databaseIsAway;
        }

        private async Task<Row?> ClaimAsync(
            string queue, Guid lockId, TimeSpan lease, IReadOnlyCollection<Guid> except, DateTimeOffset? from = null, Func<Row, bool>? mayTake = null)
        {
            if (Interlocked.Exchange(ref _answersTheClaim, null) is { } answers)
            {
                _claimIsHeld!.TrySetResult();
                await answers.Task;
            }

            Interlocked.Exchange(ref _duringTheNextClaim, null)?.Invoke();
            var taken = _dead ? null : _table.Claim(queue, lockId, lease, except, from, mayTake ?? (static _ => true));
            if (taken is null)
                Interlocked.Increment(ref _emptyClaims);
            else
                Volatile.Write(ref _emptyClaims, 0);
            return taken;
        }

        private Task HandleAsync(string payload)
        {
            var name = _table._byPayload[payload];
            _handled.Enqueue(name);
            return _handler(this, name);
        }

        private int IfAlive(Func<int> change) => _dead ? 0 : change();

        // ------------------------------------------------------------ PostgreSQL

        private (BackgroundService?, IHost?) OnPostgreSql()
        {
            var server = new PgServer { Respond = AnswerAsync, Admit = ConnectAsync };
            var dataSource = NpgsqlDataSource.Create(server.ConnectionString());
            _dropIdleConnections = dataSource.Clear;
            _resources.AddRange([server.DisposeAsync, dataSource.DisposeAsync]);
            if (Settings.Application is not null)
            {
                return Application(
                    services => services.AddSingleton(dataSource),
                    builder => builder.WithPostgreSqlTransport(Configure),
                    services => Prepare(services.GetRequiredService<PostgreSqlTransportStore>()));
            }

            var options = Options.Create(new PostgreSqlAsyncResponseTransportOptions());
            Configure(options.Value);
            var store = new PostgreSqlTransportStore(dataSource, options, Log.For<PostgreSqlTransportStore>());
            Prepare(store);
            _claim = async () => await store.TryClaimAsync("worker", Lease, CancellationToken.None) is { } taken
                ? new(
                    () => taken.AckAsync().AsTask(), () => taken.NakAsync(TimeSpan.Zero).AsTask(), () => taken.RenewAsync(CancellationToken.None).AsTask(),
                    () => taken.DeadLetterAsync(new InvalidOperationException("the job failed"), true, CancellationToken.None).AsTask())
                : null;
            var ingress = new Ingress(this);
            return (Settings.Responses
                ? new PostgreSqlResponseIngressSubscriber(options, store, ingress, Log.For<PostgreSqlResponseIngressSubscriber>())
                : new PostgreSqlWorkerSubscriber(options, store, ingress, Log.For<PostgreSqlWorkerSubscriber>()), null);

            void Configure(PostgreSqlAsyncResponseTransportOptions options)
            {
                options.LockTimeout = Lease;
                options.SubscriberRetryBaseDelay = TimeSpan.FromMilliseconds(10);
                options.SubscriberRetryMaxDelay = TimeSpan.FromMilliseconds(20);
                options.WorkerSubscriber.EmptyPollDelay = options.ResponseSubscriber.EmptyPollDelay = Poll;
                options.WorkerSubscriber.MaxConcurrency = Settings.MaxConcurrency;
                options.WorkerSubscriber.MaxDeliveryAttempts = Settings.MaxDeliveryAttempts;
            }

            void Prepare(PostgreSqlTransportStore store)
            {
                store.Clock = _table.Clock;
                DbQueueRig.Prelatch(store);
            }

            async Task<PgServer.Reply> AnswerAsync(PgServer.Statement statement)
            {
                if (statement.Contains("LISTEN"))
                    return PgServer.Reply.Command(statement.Sql);
                if (!await ArrivesAsync())
                    return PgServer.Reply.Close();

                if (statement.Contains("FOR UPDATE SKIP LOCKED"))
                {
                    if (_table.RefusesClaim() is { } refusal)
                        return PgServer.Reply.Error(refusal, "could not serialize access due to concurrent update");
                    var lookBack = Interval(@"available_at >= now\(\) - \$(\d+)");
                    if (lookBack is null && _table.LooksFromTheFront())
                        return PgServer.Reply.Error("57014", "canceling statement due to user request");
                    var taken = await ClaimAsync(
                        statement.Text(At(@"queue = \$(\d+)")!.Value)!, statement.Uuid(At(@"lock_id = \$(\d+)")!.Value), Interval(@"locked_until = now\(\) \+ \$(\d+)")!.Value,
                        At(@"<> ALL\(\$(\d+)\)") is { } list ? Uuids(statement.Parameters[list]!) : [],
                        _table.Clock.GetUtcNow() - lookBack,
                        CanSend);
                    var reply = DbClaimReply.PostgreSql(statement, taken is null ? null : AsClaimed(taken), out var sendsThePayload);
                    if (taken is not null && !CanSend(taken))
                        return PgServer.Reply.Error("22P05", "character with byte sequence 0x81 in encoding \"WIN1252\" has no equivalent in encoding \"UTF8\"");
                    if (sendsThePayload)
                        _table._payloadsSent.Enqueue(taken!.Name);
                    return reply;

                    bool CanSend(Row row)
                    {
                        DbClaimReply.PostgreSql(statement, AsClaimed(row), out var sends);
                        return !row.CannotBeSent || !sends;
                    }
                }

                if (Regex.Match(statement.Sql, @"SELECT (headers|payload)_json") is { Success: true } document)
                {
                    // One document of a claimed row.
                    var (asked, isPayload) = (_table.ById(statement.Uuid(At(@"WHERE id = \$(\d+)")!.Value)), document.Groups[1].Value == "payload");
                    if (isPayload && asked?.CannotBeSent == true)
                        return PgServer.Reply.Error("22P05", "character with byte sequence 0x81 in encoding \"WIN1252\" has no equivalent in encoding \"UTF8\"");
                    if (isPayload && asked is not null)
                        _table._payloadsSent.Enqueue(asked.Name);
                    return PgServer.Reply.Rows([("document", PgServer.Text)], [.. asked is null ? (object?[][])[] : [[isPayload ? asked.Payload : asked.Headers]]]);
                }

                if (!statement.Contains("lock_id"))
                    return PgServer.Reply.Command(statement.Sql);
                var id = statement.Uuid(At(@"WHERE id = \$(\d+)")!.Value);
                Guid? lockId = At(@"AND lock_id = \$(\d+)") is { } fence ? statement.Uuid(fence) : null;
                int? attempts = At(@"attempts = \$(\d+)") is { } count ? BinaryPrimitives.ReadInt32BigEndian(statement.Parameters[count]) : null;
                if (statement.Contains("WITH removed AS"))
                    return Tagged($"INSERT 0 {IfAlive(() => _table.Remove(id, lockId, buries: true))}");
                if (statement.Contains("SET queue ="))
                {
                    _table.BuriedHeaders.Enqueue(statement.Text(At(@"headers_json = \$(\d+)")!.Value)!);
                    return Tagged($"UPDATE {IfAlive(() => _table.Remove(id, lockId, buries: true))}");
                }

                if (statement.Contains("DELETE FROM"))
                    return Tagged($"DELETE {IfAlive(() => _table.Remove(id, lockId, buries: false))}");
                if (statement.Contains("SET available_at"))
                    return Tagged($"UPDATE {IfAlive(() => _table.Release(id, lockId, Interval(@"available_at = now\(\) \+ \$(\d+)")!.Value, attempts))}");
                return _table.RefusesRenewal(Interlocked.Increment(ref _table._renewals))
                    ? PgServer.Reply.Error("40001", "could not serialize access")
                    : Tagged($"UPDATE {IfAlive(() => _table.Renew(id, lockId, Interval(@"locked_until = now\(\) \+ \$(\d+)")!.Value, attempts, statement.Contains("available_at = now()")))}");

                static PgServer.Reply Tagged(string tag) => new(PgServer.ReplyKind.Command) { Tag = tag };

                // The driver numbers the parameters in the order in which the statement names them.
                int? At(string pattern) => Regex.Match(statement.Sql, pattern) is { Success: true } match ? int.Parse(match.Groups[1].Value, CultureInfo.InvariantCulture) - 1 : null;

                TimeSpan? Interval(string pattern) => At(pattern) is { } index
                    ? TimeSpan.FromMicroseconds(BinaryPrimitives.ReadInt64BigEndian(statement.Parameters[index])) + TimeSpan.FromDays(BinaryPrimitives.ReadInt32BigEndian(statement.Parameters[index].AsSpan(8)))
                    : null;
            }

            ClaimedRow AsClaimed(Row row) => new(row.Id, row.Payload, row.Headers, row.Attempts, row.AvailableAt, _table.Clock.GetUtcNow());

            // The binary form of uuid[]: dimensions, flags and element type, the length and lower bound, then each with its size.
            static Guid[] Uuids(byte[] array)
                => BinaryPrimitives.ReadInt32BigEndian(array) == 0
                    ? []
                    : [.. Enumerable.Range(0, BinaryPrimitives.ReadInt32BigEndian(array.AsSpan(12))).Select(index => new Guid(array.AsSpan(24 + (index * 20), 16), bigEndian: true))];
        }

        // ------------------------------------------------------------ SQL Server

        private (BackgroundService?, IHost?) OnSqlServer()
        {
            var server = new TdsServer { Respond = AnswerAsync, Admit = ConnectAsync };
            var connectionString = new SqlConnectionStringBuilder(server.ConnectionString()) { Pooling = true, ApplicationName = $"round70-{Guid.NewGuid():N}" }.ConnectionString;
            _dropIdleConnections = () => DbQueueRig.ClearPools(connectionString);
            _resources.AddRange(
            [
                server.DisposeAsync,
                () =>
                {
                    _dropIdleConnections();
                    return ValueTask.CompletedTask;
                }
            ]);
            if (Settings.Application is not null)
            {
                return Application(
                    static _ => { },
                    builder => builder.WithSqlServerTransport(Configure),
                    services => Prepare(services.GetRequiredService<SqlServerTransportStore>()));
            }

            var options = Options.Create(new SqlServerAsyncResponseTransportOptions());
            Configure(options.Value);
            var store = new SqlServerTransportStore(options, Log.For<SqlServerTransportStore>());
            Prepare(store);
            _claim = async () => await store.TryClaimAsync("worker", Lease, CancellationToken.None) is { } taken
                ? new(
                    () => taken.AckAsync().AsTask(), () => taken.NakAsync(TimeSpan.Zero).AsTask(), () => taken.RenewAsync(CancellationToken.None).AsTask(),
                    () => taken.DeadLetterAsync(new InvalidOperationException("the job failed"), true, CancellationToken.None).AsTask())
                : null;
            var ingress = new Ingress(this);
            return (Settings.Responses
                ? new SqlServerResponseIngressSubscriber(options, store, ingress, Log.For<SqlServerResponseIngressSubscriber>())
                : new SqlServerWorkerSubscriber(options, store, ingress, Log.For<SqlServerWorkerSubscriber>()), null);

            void Configure(SqlServerAsyncResponseTransportOptions options)
            {
                options.ConnectionString = connectionString;
                options.LockTimeout = Lease;
                options.SubscriberRetryBaseDelay = TimeSpan.FromMilliseconds(10);
                options.SubscriberRetryMaxDelay = TimeSpan.FromMilliseconds(20);
                options.WorkerSubscriber.EmptyPollDelay = options.ResponseSubscriber.EmptyPollDelay = Poll;
                options.WorkerSubscriber.MaxConcurrency = Settings.MaxConcurrency;
                options.WorkerSubscriber.MaxDeliveryAttempts = Settings.MaxDeliveryAttempts;
            }

            void Prepare(SqlServerTransportStore store)
            {
                store.Clock = _table.Clock;
                DbQueueRig.Prelatch(store);
            }

            async Task<TdsServer.Reply> AnswerAsync(TdsServer.Statement statement)
            {
                // A dropped connection would make the pool refuse every open for seconds; the driver takes this for passing as well.
                if (!await ArrivesAsync())
                    return TdsServer.Reply.Error(1205, "chosen as the deadlock victim");

                if (statement.Contains("WITH next AS"))
                {
                    if (_table.RefusesClaim() is { } refusal)
                        return TdsServer.Reply.Error(int.Parse(refusal, CultureInfo.InvariantCulture), "chosen as the deadlock victim");
                    var lookBack = statement.Contains("AND available_at >= DATEADD(") ? TimeSpan.FromMilliseconds(-(long)statement["negative_reach_ms"]!) : (TimeSpan?)null;
                    if (lookBack is null && _table.LooksFromTheFront())
                        return TdsServer.Reply.Error(3617, "the statement took too long");
                    var taken = await ClaimAsync(
                        (string)statement["queue"]!, (Guid)statement["lock_id"]!, TimeSpan.FromMilliseconds((long)statement["lock_timeout_ms"]!),
                        statement["except_for"] is string list ? [.. list.Split(',').Select(static id => Guid.Parse(id))] : [],
                        _table.Clock.GetUtcNow() - lookBack);
                    var reply = DbClaimReply.SqlServer(
                        statement,
                        taken is null ? null : new(taken.Id, taken.Payload, taken.Headers, taken.Attempts, taken.AvailableAt, _table.Clock.GetUtcNow()),
                        out var sendsThePayload);
                    if (sendsThePayload)
                        _table._payloadsSent.Enqueue(taken!.Name);
                    return reply;
                }

                if (!statement.Contains("lock_id"))
                    return TdsServer.Reply.Affected(1);

                // By what the statement asks for, not by the parameters that come with it.
                var fence = Regex.Match(statement.Sql, @"WHERE id = @(\w+) AND lock_id = @lock_id;");
                var (id, lockId, attempts) = (
                    (Guid)(statement[fence.Success ? fence.Groups[1].Value : "id"] ?? statement["source_id"])!,
                    fence.Success ? (Guid)statement["lock_id"]! : (Guid?)null,
                    statement["attempts"] is { } count ? Convert.ToInt32(count, CultureInfo.InvariantCulture) : (int?)null);
                if (statement.Contains("@source_id") || statement.Contains("SET queue ="))
                {
                    _table.BuriedHeaders.Enqueue((string)statement["headers_json"]!);
                    return Changed(IfAlive(() => _table.Remove(id, lockId, buries: true)));
                }

                if (statement.Contains("DELETE FROM"))
                    return Changed(IfAlive(() => _table.Remove(id, lockId, buries: false)));
                if (statement.Contains("SET available_at"))
                    return Changed(IfAlive(() => _table.Release(id, lockId, TimeSpan.FromMilliseconds((long)statement["delay_ms"]!), attempts)));
                return _table.RefusesRenewal(Interlocked.Increment(ref _table._renewals))
                    ? TdsServer.Reply.Error(1205, "chosen as the deadlock victim")
                    : Changed(IfAlive(() => _table.Renew(id, lockId, TimeSpan.FromMilliseconds((long)statement["lock_timeout_ms"]!), attempts, statement.Contains("available_at ="))));
            }

            static TdsServer.Reply Changed(int count) => new(TdsServer.ReplyKind.Results)
            {
                Results =
                [
                    new([], [], count),
                    new([("rows", TdsServer.Type.Int)], [[count]], 1),
                    new([("read_only", TdsServer.Type.Bit)], [[false]], 1)
                ]
            };
        }

        // ------------------------------------------------------------ MongoDB

        private (BackgroundService?, IHost?) OnMongoDb()
        {
            var arguments = new RenderArgs<MongoTransportMessageDocument>(BsonSerializer.LookupSerializer<MongoTransportMessageDocument>(), BsonSerializer.SerializerRegistry);
            var rawArguments = new RenderArgs<BsonDocument>(BsonSerializer.LookupSerializer<BsonDocument>(), BsonSerializer.SerializerRegistry);
            var buried = new ConcurrentDictionary<Guid, byte>();
            var messages = new Mock<IMongoCollection<MongoTransportMessageDocument>>(MockBehavior.Loose).SelfPinning();
            messages
                .Setup(collection => collection.DeleteOneAsync(It.IsAny<FilterDefinition<MongoTransportMessageDocument>>(), It.IsAny<CancellationToken>()))
                .Returns(async (FilterDefinition<MongoTransportMessageDocument> filter, CancellationToken _) =>
                {
                    await ArriveAsync();
                    var claimedBy = filter.Render(arguments);
                    var id = claimedBy["_id"].AsGuid;
                    return new DeleteResult.Acknowledged(IfAlive(() => _table.Remove(id, LockOf(claimedBy), buries: buried.ContainsKey(id))));
                });
            messages
                .Setup(collection => collection.UpdateOneAsync(
                    It.IsAny<FilterDefinition<MongoTransportMessageDocument>>(),
                    It.IsAny<UpdateDefinition<MongoTransportMessageDocument>>(),
                    It.IsAny<UpdateOptions>(),
                    It.IsAny<CancellationToken>()))
                .Returns(async (FilterDefinition<MongoTransportMessageDocument> filter, UpdateDefinition<MongoTransportMessageDocument> update, UpdateOptions _, CancellationToken _) =>
                {
                    await ArriveAsync();
                    var (claimedBy, set) = (filter.Render(arguments), update.Render(arguments).AsBsonArray[0]["$set"].AsBsonDocument);
                    var (id, lockId) = (claimedBy["_id"].AsGuid, LockOf(claimedBy));
                    int? attempts = set.TryGetValue("attempts", out var count) ? count.AsInt32 : null;
                    if (set.Contains("dead_letter_reason"))
                    {
                        if (_table.RefusesCopy(set) is { } refusal)
                            throw refusal;
                        return Updated(IfAlive(() =>
                        {
                            _table.Copies.Enqueue(set);
                            return _table.Remove(id, lockId, buries: true);
                        }));
                    }

                    if (set.Contains("lock_id"))
                        return Updated(IfAlive(() => _table.Release(id, lockId, FromNow(set["available_at"]), attempts)));
                    if (_table.RefusesRenewal(Interlocked.Increment(ref _table._renewals)))
                        throw new MongoConnectionException(MongoReplicationTimeouts.Connection, "connection reset");
                    return Updated(IfAlive(() => _table.Renew(id, lockId, FromNow(set["locked_until"]), attempts, set.Contains("available_at"))));
                });
            messages
                .Setup(collection => collection.FindOneAndUpdateAsync(
                    It.IsAny<FilterDefinition<MongoTransportMessageDocument>>(),
                    It.IsAny<UpdateDefinition<MongoTransportMessageDocument>>(),
                    It.IsAny<FindOneAndUpdateOptions<MongoTransportMessageDocument, BsonDocument>>(),
                    It.IsAny<CancellationToken>()))
                .Returns(async (FilterDefinition<MongoTransportMessageDocument> filter, UpdateDefinition<MongoTransportMessageDocument> update, FindOneAndUpdateOptions<MongoTransportMessageDocument, BsonDocument> _, CancellationToken _) =>
                {
                    // The dead-letter copy, which goes ahead of the removal of its source.
                    await ArriveAsync();
                    var copy = filter.Render(arguments)["_id"].AsGuid;
                    var written = update.Render(arguments).AsBsonArray[0]["$set"].AsBsonDocument;
                    if (_table.RefusesCopy(written) is { } refusal)
                        throw refusal;
                    _table.Copies.Enqueue(written);
                    lock (_table._gate)
                    {
                        foreach (var row in _table._rows.Where(row => MongoDbTransportStore.UnreadableDeadLetterId(new BsonBinaryData(row.Id, GuidRepresentation.Standard)) == copy))
                            buried[row.Id] = 0;
                    }

                    return null!;
                });
            var database = new Mock<IMongoDatabase>(MockBehavior.Loose).WithTestNamespace();
            database
                .Setup(db => db.GetCollection<MongoTransportMessageDocument>(It.IsAny<string>(), It.IsAny<MongoCollectionSettings>()))
                .Returns(messages.Object);

            // While a connection is held the driver knows of no server that takes writes, and whatever wants one waits in it.
            var cluster = new Mock<ICluster>();
            cluster.SetupGet(servers => servers.Description).Returns(() => Servers(Volatile.Read(ref _connects) is null ? ServerType.ReplicaSetPrimary : ServerType.ReplicaSetSecondary));
            var client = new Mock<IMongoClient>();
            client.SetupGet(driver => driver.Cluster).Returns(cluster.Object);
            client.SetupGet(instance => instance.Settings).Returns(new MongoClientSettings());
            database.SetupGet(db => db.Client).Returns(client.Object);
            database
                .Setup(db => db.RunCommandAsync(It.IsAny<Command<BsonDocument>>(), ReadPreference.Primary, It.IsAny<CancellationToken>()))
                .Returns(async () =>
                {
                    await ConnectAsync();
                    return new BsonDocument("ok", 1);
                });
            var raw = database.WithRawTransportMessages();
            raw.AnswersClaims(async (filter, update) =>
            {
                await ConnectAsync();
                await ArriveAsync();
                var (which, stage) = (filter.Render(rawArguments), update.Render(rawArguments).AsBsonArray[0].AsBsonDocument);
                var empties = stage.Contains("$replaceWith");
                var set = stage[empties ? "$replaceWith" : "$set"].AsBsonDocument;
                var taken = await ClaimAsync(
                    which["queue"].AsString, set["lock_id"].AsGuid, FromNow(set["locked_until"]),
                    which.TryGetValue("_id", out var ids) ? [.. ids["$nin"].AsBsonArray.Select(static id => id.AsGuid)] : [],
                    mayTake: row => row.Room == (empties ? Room.OnceEmptied : Room.Enough));
                if (taken is null || (empties && taken.Room is Room.Enough))
                    return null;
                if (taken.Room is Room.None || (taken.Room is Room.OnceEmptied && !empties))
                {
                    throw new MongoCommandException(
                        MongoReplicationTimeouts.Connection, "Command findAndModify failed: Resulting document after update is larger than 16777216.", new BsonDocument(),
                        new BsonDocument { ["ok"] = 0, ["code"] = 17419, ["errmsg"] = "Resulting document after update is larger than 16777216" });
                }

                return Stored(empties ? taken with { PayloadAs = BsonNull.Value } : taken);
            });
            raw
                .Setup(collection => collection.FindOneAndDeleteAsync(
                    It.IsAny<FilterDefinition<BsonDocument>>(), It.IsAny<FindOneAndDeleteOptions<BsonDocument, RawBsonDocument>>(), It.IsAny<CancellationToken>()))
                .Returns(async (FilterDefinition<BsonDocument> filter, FindOneAndDeleteOptions<BsonDocument, RawBsonDocument> _, CancellationToken _) =>
                {
                    await ArriveAsync();
                    Assert.Contains("$bsonSize", filter.Render(rawArguments).ToJson(), StringComparison.Ordinal);
                    lock (_table._gate)
                        return _table._rows.RemoveAll(static row => row.Room is Room.None) > 0 ? new RawBsonDocument(new BsonDocument("created_at", 1).ToBson()) : null!;
                });
            raw
                .Setup(collection => collection.DeleteOneAsync(It.IsAny<FilterDefinition<BsonDocument>>(), It.IsAny<CancellationToken>()))
                .Returns(async (FilterDefinition<BsonDocument> filter, CancellationToken _) =>
                {
                    await ArriveAsync();
                    var claimedBy = filter.Render(rawArguments);
                    var id = claimedBy.TryGetValue("_id", out var named) ? named.AsGuid : _table.HeldBy(claimedBy["lock_id"].AsGuid);
                    return new DeleteResult.Acknowledged(IfAlive(() => _table.Remove(id, LockOf(claimedBy), buries: buried.ContainsKey(id))));
                });

            if (Settings.Application is not null)
            {
                return Application(
                    services => services.AddSingleton(database.Object),
                    builder => builder.WithMongoDbTransport(Configure),
                    services => Prepare(services.GetRequiredService<MongoDbTransportStore>()));
            }

            var options = Options.Create(new MongoDbAsyncResponseTransportOptions());
            Configure(options.Value);
            var store = new MongoDbTransportStore(database.Object, options, logger: Log.For<MongoDbTransportStore>());
            Prepare(store);
            _claim = async () => await store.TryClaimAsync("worker", Lease, CancellationToken.None) is { } taken
                ? new(
                    () => taken.AckAsync().AsTask(), () => taken.NakAsync(TimeSpan.Zero).AsTask(), () => taken.RenewAsync(CancellationToken.None).AsTask(),
                    () => taken.DeadLetterAsync(new InvalidOperationException("the job failed"), true, CancellationToken.None).AsTask())
                : null;
            _resources.Add(() =>
            {
                store.Dispose();
                return ValueTask.CompletedTask;
            });
            var ingress = new Ingress(this);
            return (Settings.Responses
                ? new MongoDbResponseIngressSubscriber(options, store, ingress, Log.For<MongoDbResponseIngressSubscriber>())
                : new MongoDbWorkerSubscriber(options, store, ingress, Log.For<MongoDbWorkerSubscriber>()), null);

            void Configure(MongoDbAsyncResponseTransportOptions options)
            {
                options.AutoCreateIndexes = false;
                options.UseChangeStreamWake = false;
                options.LockTimeout = Lease;
                options.SubscriberRetryBaseDelay = TimeSpan.FromMilliseconds(10);
                options.SubscriberRetryMaxDelay = TimeSpan.FromMilliseconds(20);
                options.WorkerSubscriber.EmptyPollDelay = options.ResponseSubscriber.EmptyPollDelay = Poll;
                options.WorkerSubscriber.MaxConcurrency = Settings.MaxConcurrency;
                options.WorkerSubscriber.MaxDeliveryAttempts = Settings.MaxDeliveryAttempts;
            }

            void Prepare(MongoDbTransportStore store)
            {
                store.Clock = _table.Clock;
                DbQueueRig.Prelatch(store);
            }

            // The claim that a statement about one document names, or null for one that does not ask.
            static Guid? LockOf(BsonDocument filter) => filter.TryGetValue("lock_id", out var lockId) ? lockId.AsGuid : null;

            // The document as the server has it.
            static byte[] Stored(Row row)
            {
                var document = new MongoTransportMessageDocument { Id = row.Id, Queue = row.Queue, Attempts = row.Attempts, Payload = row.Payload }.ToBsonDocument();
                document["payload"] = row.PayloadAs ?? document["payload"];
                document["headers"] = new BsonArray(System.Text.Json.JsonSerializer.Deserialize<Dictionary<string, string>>(row.Headers)!
                    .Select(static header => new BsonDocument { ["k"] = header.Key, ["v"] = header.Value }));
                var bytes = document.ToBson(writerSettings: new BsonBinaryWriterSettings { MaxSerializationDepth = 1_000 });
                if (row.IsCut)
                    bytes[bytes.AsSpan().IndexOf("\"Name\""u8) + 1] = 0xC3; // the first byte of a two-byte character, and nothing after it
                return bytes;
            }

            // On another thread, as a driver does it: the caller goes on meanwhile.
            async Task ArriveAsync()
            {
                await Task.Yield();
                if (!await ArrivesAsync())
                    throw new MongoConnectionException(MongoReplicationTimeouts.Connection, "connection refused");
            }

            static UpdateResult Updated(int count) => new UpdateResult.Acknowledged(count, count, BsonNull.Value);

            static ClusterDescription Servers(ServerType type)
            {
                var (cluster, address) = (new ClusterId(), new DnsEndPoint("localhost", 27017));
                return new ClusterDescription(
                    cluster, directConnection: false, dnsMonitorException: null, ClusterType.ReplicaSet,
                    [new ServerDescription(new ServerId(cluster, address), address, type: type, state: ServerState.Connected)]);
            }

            static TimeSpan FromNow(BsonValue value) => TimeSpan.FromMilliseconds(value["$add"][1].ToDouble());
        }

        private static readonly TimeSpan Lease = TimeSpan.FromSeconds(30);
        private static readonly TimeSpan Poll = TimeSpan.FromMilliseconds(10);

        private sealed class Ingress(Host host) : IAsyncResponseIngress
        {
            public Task HandleWorkerMessageAsync(string messageJson) => host.HandleAsync(messageJson);

            public Task HandleResponseMessageAsync(string messageJson, string? correlationId) => host.HandleAsync(messageJson);
        }
    }

    private Provider Provider => provider;
}

/// <summary>Collects log lines with their levels and categories.</summary>
internal sealed class DbLeveledLog : ILoggerProvider
{
    private readonly ConcurrentQueue<(LogLevel Level, string Category, string Message)> _lines = new();

    public (LogLevel Level, string Category, string Message)[] All => [.. _lines];

    public ILogger CreateLogger(string categoryName) => new Category(this, categoryName);

    public void Dispose()
    {
    }

    private sealed class Category(DbLeveledLog owner, string name) : ILogger
    {
        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
            => owner._lines.Enqueue((logLevel, name, formatter(state, exception)));
    }
}
