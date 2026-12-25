using AsyncResponse.Testing;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;
using Xunit;

namespace AsyncResponse.Tests;

/// <summary>
/// A job that is due later than its broker can delay a message goes there in hops: each delivery ahead of the time publishes the next
/// one. An acknowledgement that is lost brings the message back beside its successor, and that must not make two jobs of one.
/// </summary>
public sealed class Round71JobHopTests
{
    private static readonly TimeSpan LongestDelay = TimeSpan.FromMinutes(15);

    private readonly VirtualTimeProvider _clock = new();
    private readonly RecordingDeferredWorkAudit _audit = new();

    /// <summary>The message comes three times ahead of its time. Its successor is out after the first.</summary>
    [Fact]
    public async Task AMessageThatComesBack_IsNotSentOnTwice()
    {
        var broker = new Broker();
        var host = NewHost(broker);
        var job = Job("report", due: TimeSpan.FromHours(3));

        for (var delivery = 0; delivery < 3; delivery++)
        {
            await host.ExecuteAsync(Read(job));
            _clock.Advance(TimeSpan.FromSeconds(30));
        }

        var next = Assert.Single(broker.Sent);
        Assert.Equal((job.JobId, 0), (next.JobId, next.RedelayStallCount));
        Assert.Empty(_audit.Ran);
    }

    /// <summary>
    /// The message comes back to another process, which cannot know of the successor, so there are two of the job. They become one
    /// as soon as one process has had both.
    /// </summary>
    [Fact]
    public async Task TwoOfOneJob_BecomeOneAgain()
    {
        var broker = new Broker();
        var (one, other) = (NewHost(broker), NewHost(broker));
        var job = Job("report", due: TimeSpan.FromHours(3));
        await one.ExecuteAsync(Read(job));
        await other.ExecuteAsync(Read(job));
        var (first, second) = (broker.Sent[0], broker.Sent[1]);
        _clock.Advance(LongestDelay);

        await one.ExecuteAsync(Read(second));
        await one.ExecuteAsync(Read(first));

        Assert.Equal(3, broker.Sent.Count);
        _clock.Advance(LongestDelay);
        await other.ExecuteAsync(Read(broker.Sent[2]));
        Assert.Equal(4, broker.Sent.Count);
    }

    /// <summary>
    /// Three processes, whose clocks are minutes apart, and a broker that loses every third acknowledgement. The job is never lost, and
    /// there is only a handful of it at any time: one for each process, and those that have just come back.
    /// </summary>
    [Fact]
    public async Task WhateverTheHostsTakeTheTimeFor_TheJobRuns_AndDoesNotMultiply()
    {
        const int aHandful = 10;
        for (var seed = 1; seed <= 50; seed++)
        {
            var random = new Random(seed);
            var broker = new Broker();
            var clocks = Enumerable.Range(0, 3).Select(_ => new VirtualTimeProvider(_clock.GetUtcNow() + TimeSpan.FromSeconds(random.Next(-300, 300)))).ToArray();
            var hosts = clocks.Select(clock => NewHost(broker, clock)).ToArray();
            var ran = _audit.Ran.Count;
            var queue = new List<(DateTimeOffset At, WorkerJobEnvelope Job)> { (_clock.GetUtcNow(), Job($"seed {seed}", due: TimeSpan.FromHours(12))) };
            for (var deliveries = 0; queue.Count > 0; deliveries++)
            {
                Assert.True(deliveries < 1_000, $"seed {seed}: the job goes round");
                queue.Sort(static (left, right) => left.At.CompareTo(right.At));
                var (at, job) = queue[0];
                queue.RemoveAt(0);
                if (at - _clock.GetUtcNow() is { Ticks: > 0 } passes)
                {
                    foreach (var clock in clocks.Append(_clock))
                        clock.Advance(passes);
                }

                var sentBefore = broker.Sent.Count;
                await hosts[random.Next(hosts.Length)].ExecuteAsync(Read(job));
                foreach (var (next, delay) in broker.Hops.Skip(sentBefore))
                    queue.Add((_clock.GetUtcNow() + delay, next));
                if (random.Next(3) == 0 && _audit.Ran.Count == ran)
                    queue.Add((_clock.GetUtcNow() + TimeSpan.FromSeconds(30), job));

                Assert.InRange(queue.Count, _audit.Ran.Count == ran ? 1 : 0, aHandful);
            }

            Assert.InRange(_audit.Ran.Count - ran, 1, aHandful);
        }
    }

    /// <summary>
    /// The id of a job is its own by contract. A producer of one's own that gives the same one to several jobs gets each of them
    /// done all the same.
    /// </summary>
    [Theory]
    [InlineData("another call")]
    [InlineData("another time")]
    public async Task JobsThatShareAnId_AreNotTakenForEachOther(string what)
    {
        var broker = new Broker();
        var host = NewHost(broker);
        var one = Job("report", due: TimeSpan.FromHours(3));
        var other = Job(what == "another call" ? "invoice" : "report", due: what == "another time" ? TimeSpan.FromHours(2) : TimeSpan.FromHours(3));
        other.JobId = one.JobId;

        await host.ExecuteAsync(Read(one));
        await host.ExecuteAsync(Read(other));

        Assert.Equal(2, broker.Sent.Count);
    }

    /// <summary>A successor that the broker has not taken replaces nothing, and nor does one of a job without an id.</summary>
    [Fact]
    public async Task OnlyASuccessorThatIsOut_AndIsKnownByItsId_ReplacesTheMessage()
    {
        var broker = new Broker { Refuses = true };
        var host = NewHost(broker);
        var job = Job("report", due: TimeSpan.FromHours(3));
        await Assert.ThrowsAsync<IOException>(() => host.ExecuteAsync(Read(job)));
        broker.Refuses = false;
        await host.ExecuteAsync(Read(job));
        Assert.Single(broker.Sent);

        var nameless = Job("report", due: TimeSpan.FromHours(3));
        nameless.JobId = null;
        await host.ExecuteAsync(Read(nameless));
        await host.ExecuteAsync(Read(nameless));

        Assert.Equal(3, broker.Sent.Count);
    }

    private WorkerJobExecutor NewHost(Broker broker, TimeProvider? clock = null)
        => new(
            new ServiceCollection().AddSingleton<IDeferredWorkAudit>(_audit).BuildServiceProvider().GetRequiredService<IServiceScopeFactory>(),
            NullLogger<WorkerJobExecutor>.Instance,
            broker,
            clock ?? _clock);

    private WorkerJobEnvelope Job(string work, TimeSpan due) => new()
    {
        Call = CallbackExpressionConverter.ToReflectionCall<IDeferredWorkAudit>(audit => audit.RanAsync(work)),
        JobId = Guid.NewGuid().ToString("N"),
        NotBeforeUtc = _clock.GetUtcNow().UtcDateTime + due
    };

    /// <summary>What a consumer makes of the message.</summary>
    private static WorkerJobEnvelope Read(WorkerJobEnvelope sent) => AsyncResponseJson.Deserialize<WorkerJobEnvelope>(AsyncResponseJson.Serialize(sent))!;

    /// <summary>Takes messages, with a delay of a quarter of an hour at most.</summary>
    private sealed class Broker : IDelayedWorkerTransport
    {
        public List<(WorkerJobEnvelope Job, TimeSpan Delay)> Hops { get; } = [];

        public List<WorkerJobEnvelope> Sent => Hops.ConvertAll(static hop => hop.Job);

        public bool Refuses { get; set; }

        public TimeSpan MaxPublishDelay => LongestDelay;

        public Task PublishAsync(WorkerJobEnvelope job, CancellationToken cancellationToken = default) => throw new NotSupportedException();

        public Task PublishAsync(WorkerJobEnvelope job, TimeSpan delay, CancellationToken cancellationToken = default)
        {
            if (Refuses)
                return Task.FromException(new IOException("the broker is full"));

            Hops.Add((job, delay));
            return Task.CompletedTask;
        }
    }
}
