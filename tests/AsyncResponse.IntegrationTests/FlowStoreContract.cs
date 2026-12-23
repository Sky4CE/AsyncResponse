using AsyncResponse.DurableFlows;
using System.Text.Json;
using Xunit;

namespace AsyncResponse.IntegrationTests;

/// <summary>
/// The durable-flow store contract, shared by every store's test class. Each store package gets the
/// same assertions run against a real server, so the contract lives here rather than being restated
/// per store — and so store tests can be split across batches without duplicating it.
/// </summary>
internal static class FlowStoreContract
{
    internal static async Task EventuallyAsync(Func<Task> action, TimeSpan? budget = null)
    {
        var timeout = budget ?? TimeSpan.FromSeconds(30);
        var deadline = DateTime.UtcNow + timeout;
        Exception? last = null;
        while (DateTime.UtcNow < deadline)
        {
            try
            {
                await action();
                return;
            }
            catch (Exception ex)
            {
                last = ex;
                await Task.Delay(500);
            }
        }

        throw new TimeoutException($"The backing store did not become ready within {timeout}.", last);
    }

    /// <param name="store">The store under test.</param>
    /// <param name="expiryTtl">The shortest time to live the store can tell apart from none.</param>
    /// <param name="expiryDelay">How long to wait until such a ledger must read as gone.</param>
    /// <param name="seedRawStateAsync">Writes a raw ledger under a flow id, as another build would.</param>
    /// <param name="openAnother">
    /// Opens one more store on the same data. The contention contract gives each contender a store of its
    /// own, which stands for a process of its own; without this they share <paramref name="store"/>.
    /// </param>
    internal static async Task AssertStoreContractAsync(
        IFlowStateStore store,
        TimeSpan? expiryTtl = null,
        TimeSpan? expiryDelay = null,
        Func<string, string, Task>? seedRawStateAsync = null,
        Func<IFlowStateStore>? openAnother = null)
    {
        var state = CreateState("flow-itest");

        Assert.True(await store.TryCreateAsync(state.FlowId!, state, TimeSpan.FromMinutes(5)));
        var loaded = await store.LoadAsync(state.FlowId!);
        Assert.NotNull(loaded);
        Assert.Equal(FlowRunStatus.Running, loaded!.Status);
        Assert.True(loaded.Steps!["step-a"].Completed);

        state.Status = FlowRunStatus.Succeeded;
        state.LastMessage = "done";
        state.Revision = 1;
        Assert.True(await store.TryUpdateAsync(state.FlowId!, state, 0, TimeSpan.FromMinutes(5)));
        Assert.Equal(FlowRunStatus.Succeeded, (await store.LoadAsync(state.FlowId!))!.Status);

        Assert.True(await store.TryCreateAsync("expired-flow", CreateState("expired-flow"), expiryTtl ?? TimeSpan.FromMilliseconds(1)));
        await Task.Delay(expiryDelay ?? TimeSpan.FromMilliseconds(30));
        Assert.Null(await store.LoadAsync("expired-flow"));

        var concurrent = store;
        var replacement = CreateState("expired-flow");
        Assert.True(await concurrent.TryCreateAsync("expired-flow", replacement, TimeSpan.FromMinutes(5)));
        Assert.NotNull(await store.LoadAsync("expired-flow"));
        Assert.True(await store.TryDeleteAsync("expired-flow"));

        var concurrentFlowId = $"flow-concurrency-{Guid.NewGuid():N}";
        var createResults = await Task.WhenAll(
            Enumerable.Range(0, 16)
                .Select(_ => concurrent.TryCreateAsync(
                    concurrentFlowId,
                    CreateState(concurrentFlowId),
                    TimeSpan.FromMinutes(5))));
        Assert.Single(createResults, static created => created);

        var concurrentState = await store.LoadAsync(concurrentFlowId);
        Assert.NotNull(concurrentState);
        Assert.Equal(0, concurrentState!.Revision);

        Assert.True(await concurrent.TryAcquireLeaseAsync(
            concurrentFlowId,
            "owner-a",
            TimeSpan.FromMinutes(1)));
        Assert.False(await concurrent.TryAcquireLeaseAsync(
            concurrentFlowId,
            "owner-b",
            TimeSpan.FromMinutes(1)));

        concurrentState.Status = FlowRunStatus.Succeeded;
        concurrentState.Revision = 1;
        Assert.False(await concurrent.TryUpdateAsync(
            concurrentFlowId,
            concurrentState,
            expectedRevision: 0,
            TimeSpan.FromMinutes(5),
            leaseId: "owner-b"));
        Assert.True(await concurrent.TryUpdateAsync(
            concurrentFlowId,
            concurrentState,
            expectedRevision: 0,
            TimeSpan.FromMinutes(5),
            leaseId: "owner-a"));
        // Another write against the revision that one moved on from is refused and changes nothing. It
        // carries another ledger, as another write does: offered the very ledger it already holds, a
        // store whose client repeats a write after a lost answer may say it is written (DynamoDB).
        concurrentState.LastMessage = "a late write";
        Assert.False(await concurrent.TryUpdateAsync(
            concurrentFlowId,
            concurrentState,
            expectedRevision: 0,
            TimeSpan.FromMinutes(5),
            leaseId: "owner-a"));
        var kept = (await store.LoadAsync(concurrentFlowId))!;
        Assert.Equal(1, kept.Revision);
        Assert.Equal("started", kept.LastMessage);

        Assert.False(await concurrent.TryRenewLeaseAsync(
            concurrentFlowId,
            "owner-b",
            TimeSpan.FromMinutes(1)));
        Assert.True(await concurrent.TryRenewLeaseAsync(
            concurrentFlowId,
            "owner-a",
            TimeSpan.FromMinutes(1)));
        await concurrent.ReleaseLeaseAsync(concurrentFlowId, "owner-b");
        Assert.False(await concurrent.TryAcquireLeaseAsync(
            concurrentFlowId,
            "owner-b",
            TimeSpan.FromMinutes(1)));
        await concurrent.ReleaseLeaseAsync(concurrentFlowId, "owner-a");
        Assert.True(await concurrent.TryAcquireLeaseAsync(
            concurrentFlowId,
            "owner-b",
            TimeSpan.FromMinutes(1)));
        await concurrent.ReleaseLeaseAsync(concurrentFlowId, "owner-b");
        Assert.True(await store.TryDeleteAsync(concurrentFlowId));

        Assert.True(await store.TryDeleteAsync(state.FlowId!));
        Assert.Null(await store.LoadAsync(state.FlowId!));
        Assert.False(await store.TryDeleteAsync(state.FlowId!));

        await AssertLeaseExpiryContractAsync(store);
        await AssertLeaseObservationContractAsync(store);
        await AssertMissingFlowContractAsync(store);
        await AssertLargeStateContractAsync(store);
        await AssertCaseSensitiveFlowIdContractAsync(store);
        await AssertSchemaVersionContractAsync(store, seedRawStateAsync);
        await AssertContentionContractAsync(openAnother ?? (() => store));
    }

    /// <summary>
    /// Flow ids are compared ORDINALLY by the engine, so two ids differing only in case are two
    /// different flows — and the store has to agree. It is the store that can disagree: SQL Server
    /// and MySQL columns inherit the database collation, and the common default is
    /// case-insensitive, which makes the second create collide on the primary key and a load
    /// return the OTHER run's state. Both stores now pin a binary collation on the column; this
    /// contract is what proves it, on every store the library ships.
    /// </summary>
    private static async Task AssertCaseSensitiveFlowIdContractAsync(IFlowStateStore store)
    {
        var suffix = Guid.NewGuid().ToString("N");
        var lower = $"flow-case-{suffix}";
        var upper = lower.ToUpperInvariant();

        Assert.True(await store.TryCreateAsync(lower, CreateState(lower), TimeSpan.FromMinutes(5)));
        Assert.True(
            await store.TryCreateAsync(upper, CreateState(upper), TimeSpan.FromMinutes(5)),
            "a flow id differing only in case is a DIFFERENT flow and must be creatable");

        Assert.Equal(lower, (await store.LoadAsync(lower))!.FlowId);
        Assert.Equal(upper, (await store.LoadAsync(upper))!.FlowId);

        // Leases are keyed by the same id, so a case-folding store would also let one run steal
        // the other's execution lease.
        Assert.True(await store.TryAcquireLeaseAsync(lower, "owner-lower", TimeSpan.FromMinutes(1)));
        Assert.True(await store.TryAcquireLeaseAsync(upper, "owner-upper", TimeSpan.FromMinutes(1)));
        await store.ReleaseLeaseAsync(lower, "owner-lower");
        await store.ReleaseLeaseAsync(upper, "owner-upper");

        Assert.True(await store.TryDeleteAsync(lower));
        Assert.NotNull(await store.LoadAsync(upper));
        Assert.True(await store.TryDeleteAsync(upper));
    }

    /// <summary>
    /// A lease has to expire on its own. The executor's crash-recovery path depends on it: a worker
    /// that dies mid-flow never releases its lease, and if the store honoured that lease forever the
    /// run would be unrecoverable — stuck Running with an owner that no longer exists.
    /// </summary>
    private static async Task AssertLeaseExpiryContractAsync(IFlowStateStore store)
    {
        var flowId = $"flow-lease-expiry-{Guid.NewGuid():N}";
        Assert.True(await store.TryCreateAsync(flowId, CreateState(flowId), TimeSpan.FromMinutes(5)));

        // Refused under a lease that cannot lapse before the question is asked, however slow the machine;
        // then renewed for just long enough to expire during the test.
        Assert.True(await store.TryAcquireLeaseAsync(flowId, "dead-worker", TimeSpan.FromMinutes(1)));
        Assert.False(await store.TryAcquireLeaseAsync(flowId, "live-worker", TimeSpan.FromMinutes(1)));
        Assert.True(await store.TryRenewLeaseAsync(flowId, "dead-worker", TimeSpan.FromMilliseconds(250)));

        // Poll rather than sleep once: stores differ in clock granularity (DynamoDB's TTL epoch is
        // whole seconds), so the steal becomes possible at slightly different moments.
        await EventuallyAsync(async () =>
            Assert.True(
                await store.TryAcquireLeaseAsync(flowId, "live-worker", TimeSpan.FromMinutes(1)),
                "an expired lease must become stealable"),
            TimeSpan.FromSeconds(15));

        // Renewing a lease you no longer hold must fail, or two workers would both believe they own
        // the run and both write checkpoints.
        Assert.False(await store.TryRenewLeaseAsync(flowId, "dead-worker", TimeSpan.FromMinutes(1)));
        Assert.True(await store.TryRenewLeaseAsync(flowId, "live-worker", TimeSpan.FromMinutes(1)));

        // Releasing a lease you do not hold is a no-op, not a theft.
        await store.ReleaseLeaseAsync(flowId, "dead-worker");
        Assert.False(await store.TryAcquireLeaseAsync(flowId, "third-worker", TimeSpan.FromMinutes(1)));

        await store.ReleaseLeaseAsync(flowId, "live-worker");
        Assert.True(await store.TryDeleteAsync(flowId));
    }

    /// <summary>
    /// Several workers want one run at the same moment: a redelivery meets the execution it repeats, a
    /// lapsed lease is offered to every replica. Everything above asks one caller at a time, and the
    /// engine relies on more. Of all who ask at once exactly one gets the lease; exactly one write per
    /// revision lands; an owner whose lease has lapsed writes nothing, whether or not anybody has taken
    /// over yet; and a renewal and a takeover that meet at the expiry never both succeed.
    /// </summary>
    /// <param name="open">Called once per contender.</param>
    private static async Task AssertContentionContractAsync(Func<IFlowStateStore> open)
    {
        const int contenders = 16;
        const int expiryRaces = 25;
        var ttl = TimeSpan.FromMinutes(5);
        var lease = TimeSpan.FromMinutes(1);
        var stores = new IFlowStateStore[contenders];
        for (var i = 0; i < contenders; i++)
        {
            stores[i] = open();
            Assert.Null(await stores[i].LoadAsync($"flow-warm-{Guid.NewGuid():N}")); // the first-use schema work, before any race
        }

        var flowId = $"flow-contended-{Guid.NewGuid():N}";
        Assert.True(await stores[0].TryCreateAsync(flowId, CreateState(flowId), ttl));

        // A free lease, and then one revision under the winner's lease.
        var owner = $"owner-{SingleWinner("a free lease", await RaceAsync(contenders, i => stores[i].TryAcquireLeaseAsync(flowId, $"owner-{i}", lease)))}";
        Assert.Equal(owner, (await stores[0].ObserveLeaseAsync(flowId))!.LeaseId);
        var saver = SingleWinner("one revision", await RaceAsync(contenders, i => stores[i].TryUpdateAsync(flowId, Checkpoint(1, $"save-{i}"), 0, ttl, owner)));
        var saved = (await stores[0].LoadAsync(flowId))!;
        Assert.Equal(1, saved.Revision);
        Assert.Equal($"save-{saver}", saved.LastMessage);

        // A lapsed lease writes nothing, although nobody has taken it over yet. "Lapsed" is the store's
        // own verdict, never this test's clock. (A renewal that still lands leaves a 1 ms lease behind.)
        await stores[0].ReleaseLeaseAsync(flowId, owner);
        Assert.True(await stores[0].TryAcquireLeaseAsync(flowId, "dead", TimeSpan.FromMilliseconds(300)));
        await EventuallyAsync(async () =>
            Assert.False(
                await stores[0].TryRenewLeaseAsync(flowId, "dead", TimeSpan.FromMilliseconds(1)),
                "a lapsed lease must stop being renewable"),
            TimeSpan.FromSeconds(15));
        Assert.False(await stores[0].TryUpdateAsync(flowId, Checkpoint(2, "from the grave"), 1, ttl, "dead"), "a checkpoint under a lapsed lease landed");

        // The takeover, by everybody at once. The dead owner then comes back and changes nothing.
        var successor = $"successor-{SingleWinner("a lapsed lease", await RaceAsync(contenders, i => stores[i].TryAcquireLeaseAsync(flowId, $"successor-{i}", lease)))}";
        Assert.False(await stores[0].TryUpdateAsync(flowId, Checkpoint(2, "from the grave"), 1, ttl, "dead"));
        Assert.False(await stores[0].TryRenewLeaseAsync(flowId, "dead", lease));
        await stores[0].ReleaseLeaseAsync(flowId, "dead");
        Assert.Equal(successor, (await stores[1].ObserveLeaseAsync(flowId))!.LeaseId);

        // The successor goes on, and the current read, which MongoDB and Cosmos DB implement separately,
        // shows it to another process.
        Assert.True(await stores[2].TryUpdateAsync(flowId, Checkpoint(2, "carried on"), 1, ttl, successor));
        var current = await stores[3].LoadCurrentAsync(flowId);
        Assert.NotNull(current);
        Assert.Equal(2, current.Revision);
        Assert.Equal("carried on", current.LastMessage);
        await stores[0].ReleaseLeaseAsync(flowId, successor);
        Assert.True(await stores[0].TryDeleteAsync(flowId));

        // The owner's renewal against another worker's takeover, both at about the moment the lease
        // lapses. Either may win, and so may neither.
        for (var race = 0; race < expiryRaces; race++)
        {
            var raced = $"flow-expiry-{race}-{Guid.NewGuid():N}";
            Assert.True(await stores[0].TryCreateAsync(raced, CreateState(raced), ttl));
            Assert.True(await stores[0].TryAcquireLeaseAsync(raced, "old", TimeSpan.FromMilliseconds(80)));
            await Task.Delay(Random.Shared.Next(55, 95));

            var won = await RaceAsync(2, i => i == 0 ? RenewAsync(raced) : stores[1].TryAcquireLeaseAsync(raced, "new", lease));
            Assert.False(won[0] && won[1], "the old owner renewed its lease AND another worker took it over");
            Assert.Equal(won[1] ? "new" : "old", (await stores[2].ObserveLeaseAsync(raced))!.LeaseId);
            Assert.True(await stores[0].TryDeleteAsync(raced));
        }

        FlowState Checkpoint(long revision, string message)
        {
            var state = CreateState(flowId);
            state.Revision = revision;
            state.LastMessage = message;
            return state;
        }

        async Task<bool> RenewAsync(string raced)
        {
            try
            {
                return await stores[0].TryRenewLeaseAsync(raced, "old", lease);
            }
            catch (InvalidOperationException ex) when (ex.Message.Contains("ETag race", StringComparison.Ordinal))
            {
                return false; // Cosmos DB reports a renewal that kept losing to other writes this way
            }
        }

        static async Task<bool[]> RaceAsync(int count, Func<int, Task<bool>> attempt)
        {
            var go = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var attempts = Enumerable.Range(0, count).Select(async i =>
            {
                await go.Task;
                return await attempt(i);
            }).ToArray();
            go.SetResult();
            return await Task.WhenAll(attempts);
        }

        static int SingleWinner(string what, bool[] won)
        {
            var winners = Enumerable.Range(0, won.Length).Where(i => won[i]).ToArray();
            Assert.True(winners.Length == 1, $"{what}: {winners.Length} of {won.Length} concurrent callers won ({string.Join(", ", winners)})");
            return winners[0];
        }
    }

    /// <summary>
    /// <see cref="IFlowStateStore.ObserveLeaseAsync"/> reports the lease exactly as persisted. A
    /// wake-up that finds the lease held compares two observations: a different owner, or a later
    /// expiry under the same owner, proves a live worker acquired or renewed in between; a lease
    /// that never changes is a dead holder's and is waited out to its persisted expiry. So the
    /// store must (a) answer at all — <c>null</c> means "cannot report leases", which no built-in
    /// store may say, (b) say <see cref="FlowLeaseObservation.Unheld"/> when nobody holds it, (c)
    /// keep reporting a LAPSED lease unchanged rather than judging it against a clock, and (d)
    /// make every renewal visible as a strictly later UTC expiry.
    /// <para>
    /// Most stores stamp the expiry on the SERVER clock, so observations are compared with each
    /// other; the local clock is only ever used as a ±1 minute sanity bound.
    /// </para>
    /// </summary>
    internal static async Task AssertLeaseObservationContractAsync(IFlowStateStore store)
    {
        // A flow that was never created is Unheld — not null, and not an exception.
        AssertUnheld(await store.ObserveLeaseAsync($"flow-observe-missing-{Guid.NewGuid():N}"), "a flow that does not exist");

        var flowId = $"flow-observe-{Guid.NewGuid():N}";
        Assert.True(await store.TryCreateAsync(flowId, CreateState(flowId), TimeSpan.FromMinutes(5)));
        AssertUnheld(await store.ObserveLeaseAsync(flowId), "a ledger nobody has leased");

        // Acquire: the owner, and a UTC expiry about one lease duration ahead.
        var before = DateTime.UtcNow;
        Assert.True(await store.TryAcquireLeaseAsync(flowId, "owner-a", TimeSpan.FromMinutes(1)));
        var acquired = AssertHeld(await store.ObserveLeaseAsync(flowId), "owner-a");
        Assert.InRange(acquired.ExpiresAtUtc!.Value, before, DateTime.UtcNow.AddMinutes(2));

        // Untouched means unchanged: two observations of the same lease are identical. This is
        // the "dead holder" reading, so nothing may drift between reads (no re-rounding, no
        // clock-derived value).
        var unchanged = AssertHeld(await store.ObserveLeaseAsync(flowId), "owner-a");
        Assert.Equal(acquired.ExpiresAtUtc, unchanged.ExpiresAtUtc);

        // A heartbeat with the SAME duration moves the expiry strictly forward. The pause clears
        // the coarsest expiry precision any store keeps (MongoDB and DynamoDB: one millisecond).
        await Task.Delay(50);
        Assert.True(await store.TryRenewLeaseAsync(flowId, "owner-a", TimeSpan.FromMinutes(1)));
        var heartbeat = AssertHeld(await store.ObserveLeaseAsync(flowId), "owner-a");
        Assert.True(
            heartbeat.ExpiresAtUtc > acquired.ExpiresAtUtc,
            $"a renewal must move the persisted expiry strictly forward ({acquired.ExpiresAtUtc:O} -> {heartbeat.ExpiresAtUtc:O})");

        // A renewal with a longer duration: same owner, later by the difference between the two
        // durations — measured between observations, so store clock skew cancels out.
        Assert.True(await store.TryRenewLeaseAsync(flowId, "owner-a", TimeSpan.FromMinutes(5)));
        var renewed = AssertHeld(await store.ObserveLeaseAsync(flowId), "owner-a");
        Assert.InRange(
            renewed.ExpiresAtUtc!.Value - heartbeat.ExpiresAtUtc!.Value,
            TimeSpan.FromMinutes(4) - TimeSpan.FromSeconds(1),
            TimeSpan.FromMinutes(5));

        // A refused acquire writes nothing, so it must not read as a change either.
        Assert.False(await store.TryAcquireLeaseAsync(flowId, "owner-b", TimeSpan.FromMinutes(1)));
        var afterRefusal = AssertHeld(await store.ObserveLeaseAsync(flowId), "owner-a");
        Assert.Equal(renewed.ExpiresAtUtc, afterRefusal.ExpiresAtUtc);

        await store.ReleaseLeaseAsync(flowId, "owner-a");
        AssertUnheld(await store.ObserveLeaseAsync(flowId), "a released lease");

        // A LAPSED lease is still reported, raw. "Lapsed" is the store's own verdict — its holder
        // can no longer renew it — never this test's clock. (A renewal that does land leaves a
        // 1 ms lease behind, so the next poll fails.)
        Assert.True(await store.TryAcquireLeaseAsync(flowId, "dead-worker", TimeSpan.FromMilliseconds(250)));
        await EventuallyAsync(async () =>
            Assert.False(
                await store.TryRenewLeaseAsync(flowId, "dead-worker", TimeSpan.FromMilliseconds(1)),
                "a lapsed lease must stop being renewable"),
            TimeSpan.FromSeconds(15));

        var lapsed = AssertHeld(await store.ObserveLeaseAsync(flowId), "dead-worker");
        Assert.True(lapsed.ExpiresAtUtc < DateTime.UtcNow.AddMinutes(1), "a lapsed lease's persisted expiry is not in the future");
        var stillLapsed = AssertHeld(await store.ObserveLeaseAsync(flowId), "dead-worker");
        Assert.Equal(lapsed.ExpiresAtUtc, stillLapsed.ExpiresAtUtc);

        // The takeover is visible as a different owner with a later expiry — the "live" reading.
        Assert.True(await store.TryAcquireLeaseAsync(flowId, "live-worker", TimeSpan.FromMinutes(1)));
        var takenOver = AssertHeld(await store.ObserveLeaseAsync(flowId), "live-worker");
        Assert.True(takenOver.ExpiresAtUtc > lapsed.ExpiresAtUtc);

        await store.ReleaseLeaseAsync(flowId, "live-worker");
        Assert.True(await store.TryDeleteAsync(flowId));
        AssertUnheld(await store.ObserveLeaseAsync(flowId), "a deleted ledger");

        static FlowLeaseObservation AssertHeld(FlowLeaseObservation? observation, string expectedOwner)
        {
            Assert.True(
                observation is not null,
                "ObserveLeaseAsync returned null, which means \"this store cannot report leases\" — every built-in store must (a decorator that does not forward the call downgrades its inner store the same way)");
            Assert.Equal(expectedOwner, observation!.LeaseId);
            Assert.NotNull(observation.ExpiresAtUtc);
            Assert.Equal(DateTimeKind.Utc, observation.ExpiresAtUtc!.Value.Kind);
            return observation;
        }

        static void AssertUnheld(FlowLeaseObservation? observation, string what)
        {
            Assert.True(
                observation is not null,
                $"ObserveLeaseAsync returned null for {what}; null means \"this store cannot report leases\" — nobody holding it is FlowLeaseObservation.Unheld");
            Assert.Null(observation!.LeaseId);
            Assert.Null(observation.ExpiresAtUtc);
        }
    }

    /// <summary>
    /// Every operation on an unknown flow id answers "no" rather than throwing or inventing a row.
    /// The executor probes state it may never have written — a resume kick for an expired run, a
    /// callback arriving after the TTL swept the state.
    /// </summary>
    private static async Task AssertMissingFlowContractAsync(IFlowStateStore store)
    {
        var missing = $"flow-missing-{Guid.NewGuid():N}";

        Assert.Null(await store.LoadAsync(missing));
        Assert.False(await store.TryDeleteAsync(missing));
        Assert.False(await store.TryAcquireLeaseAsync(missing, "owner", TimeSpan.FromMinutes(1)));
        Assert.False(await store.TryRenewLeaseAsync(missing, "owner", TimeSpan.FromMinutes(1)));
        // Revision 1 against an expected 0: the store requires the new revision to increment the
        // expected one, so a well-formed update is what proves the "no such flow" answer rather than
        // an argument check firing first.
        var update = CreateState(missing);
        update.Revision = 1;
        Assert.False(await store.TryUpdateAsync(missing, update, expectedRevision: 0, TimeSpan.FromMinutes(5)));

        // Releasing a lease on a flow that does not exist must not throw either.
        await store.ReleaseLeaseAsync(missing, "owner");
    }

    /// <summary>
    /// A real flow accumulates state: a step per remote call, a memoized result per step, a values
    /// bag. This writes a state far larger than the tidy fixtures above to catch a store whose column
    /// or document silently truncates — the failure mode where a flow resumes with its later steps
    /// missing and re-executes work it already did.
    /// </summary>
    private static async Task AssertLargeStateContractAsync(IFlowStateStore store)
    {
        var flowId = $"flow-large-{Guid.NewGuid():N}";
        var state = CreateState(flowId);
        state.Steps = new Dictionary<string, FlowStepState>(StringComparer.Ordinal);
        state.Values = new Dictionary<string, string>(StringComparer.Ordinal);

        // ~64 KiB of state: past every "small text" column default, well under Cosmos's 2 MB item
        // ceiling and Mongo's 16 MB document ceiling, so it is a portable "large" for all ten stores.
        var chunk = new string('y', 512);
        for (var i = 0; i < 64; i++)
        {
            state.Steps[$"step-{i:00}"] = new FlowStepState
            {
                Completed = true,
                ResultJson = JsonSerializer.Serialize(new { index = i, blob = chunk }),
                CompletedAtUtc = DateTime.UtcNow
            };
            state.Values[$"value-{i:00}"] = JsonSerializer.Serialize(chunk);
        }

        Assert.True(await store.TryCreateAsync(flowId, state, TimeSpan.FromMinutes(5)));

        var loaded = await store.LoadAsync(flowId);
        Assert.NotNull(loaded);
        Assert.Equal(64, loaded!.Steps!.Count);
        Assert.Equal(64, loaded.Values!.Count);
        Assert.Contains(chunk, loaded.Steps["step-63"].ResultJson);
        Assert.True(await store.TryDeleteAsync(flowId));
    }

    /// <summary>
    /// A state written by a newer build must be refused, not executed against. Silently loading a
    /// schema this build does not understand is how a rolling deploy runs a flow with half its
    /// checkpoints invisible.
    /// <para>
    /// "Refused" means <see cref="FlowStateUnreadableException"/>, not <c>null</c>. Returning null
    /// says the run does not exist, and every caller answers that by acknowledging the wake-up and
    /// stopping — which is precisely the failure this contract exists to prevent: the ledger stays
    /// <c>Running</c> and the message that would have resumed it is gone. Throwing routes the
    /// delivery to the transport's retry/dead-letter path instead, where a replica that can read
    /// the ledger gets its turn.
    /// </para>
    /// </summary>
    private static async Task AssertSchemaVersionContractAsync(IFlowStateStore store, Func<string, string, Task>? seedRawStateAsync)
    {
        var flowId = $"flow-schema-{Guid.NewGuid():N}";
        var future = CreateState(flowId);
        future.SchemaVersion = FlowStateSchema.Current + 1;

        await Assert.ThrowsAnyAsync<ArgumentException>(
            () => store.TryCreateAsync(flowId, future, TimeSpan.FromMinutes(5)));

        // The write was rejected, so nothing was ever stored — this id really is absent, and null
        // is the right answer for it.
        Assert.Null(await store.LoadAsync(flowId));

        // Write rejection alone cannot catch a backend-specific READ regression: state written by
        // a NEWER build reaches this build through the database, never through this build's write
        // API. Callers that can write a raw record seed one and the read path must refuse it.
        if (seedRawStateAsync is not null)
        {
            var rawFlowId = $"flow-schema-raw-{Guid.NewGuid():N}";
            var rawFuture = CreateState(rawFlowId);
            rawFuture.SchemaVersion = FlowStateSchema.Current + 1;
            await seedRawStateAsync(rawFlowId, JsonSerializer.Serialize(rawFuture));

            var unreadable = await Assert.ThrowsAsync<FlowStateUnreadableException>(
                () => store.LoadAsync(rawFlowId));
            Assert.Equal(rawFlowId, unreadable.FlowId);
            Assert.Contains(
                $"schema version is {FlowStateSchema.Current + 1}",
                unreadable.Reason,
                StringComparison.Ordinal);

            // The same rule one level down: a row whose contents this build cannot bind to a
            // FlowState at all. The schema gate above only fires on a document that binds far
            // enough to expose a version, so a corrupt row takes a different path and needs its
            // own case.
            //
            // It has to be SYNTACTICALLY valid JSON that is semantically wrong — here, a revision
            // that is not a number. A raw `{not-json` cannot be used: PostgreSQL's `state_json` is
            // `jsonb`, so the seed itself fails with 22P02 before the read path is ever reached,
            // and the case would only be exercised on the stores with a text column.
            var corruptFlowId = $"flow-corrupt-raw-{Guid.NewGuid():N}";
            await seedRawStateAsync(corruptFlowId, """{"SchemaVersion":1,"Revision":"not-a-number"}""");

            var corrupt = await Assert.ThrowsAsync<FlowStateUnreadableException>(
                () => store.LoadAsync(corruptFlowId));
            Assert.Equal(corruptFlowId, corrupt.FlowId);
            Assert.Contains("malformed", corrupt.Reason, StringComparison.Ordinal);
        }
    }

    /// <summary>Retries an assertion until it holds or the budget expires, then lets it through.</summary>
    private static async Task EventuallyAsync(Func<Task> assertion, TimeSpan budget)
    {
        var deadline = DateTime.UtcNow + budget;
        while (true)
        {
            try
            {
                await assertion();
                return;
            }
            catch when (DateTime.UtcNow < deadline)
            {
                await Task.Delay(250);
            }
        }
    }

    internal static FlowState CreateState(string flowId)
        => new()
        {
            FlowId = flowId,
            FlowTypeName = typeof(FlowStoreContract).FullName,
            InputTypeName = typeof(int).FullName,
            InputJson = JsonSerializer.Serialize(7),
            Status = FlowRunStatus.Running,
            LastMessage = "started",
            CreatedAtUtc = DateTime.UtcNow,
            UpdatedAtUtc = DateTime.UtcNow,
            Steps = new Dictionary<string, FlowStepState>(StringComparer.Ordinal)
            {
                ["step-a"] = new() { Completed = true, ResultJson = "123", CompletedAtUtc = DateTime.UtcNow }
            }
        };

    internal static string NewIdentifier(string prefix, int maxLength)
    {
        var identifier = $"{prefix}_{Guid.NewGuid():N}";
        return identifier.Length <= maxLength ? identifier : identifier[..maxLength];
    }
}
