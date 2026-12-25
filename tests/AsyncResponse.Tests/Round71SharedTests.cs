using System.Diagnostics.Metrics;
using System.Reflection;
using AsyncResponse.Testing;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Xunit;

namespace AsyncResponse.Tests;

/// <summary>
/// What every subscriber shares: when it takes its first job, how a long failure is reported, and what the health check and
/// the gauges learn of it. The helpers under src/Transports/Shared are compiled into each transport; one copy stands for all.
/// </summary>
public sealed class Round71SharedTests
{
    private static readonly TimeSpan HangGuard = TimeSpan.FromSeconds(30);
    private static readonly Assembly Transport = typeof(AsyncResponse.Transports.NATS.NatsAsyncResponseTransportOptions).Assembly;

    private readonly VirtualTimeProvider _clock = new();

    // ------------------------------------------------------------------------------- the first job

    private static object NewGate(IHostApplicationLifetime? lifetime, SubscriberStates? states)
        => Activator.CreateInstance(Transport.GetType("AsyncResponse.Transports.WorkerIntakeGate", throwOnError: true)!, [lifetime, states])!;

    private static Task WaitUntilOpenAsync(object gate, SubscriberState? state, ILogger logger, TimeProvider clock, CancellationToken stopping)
        => (Task)gate.GetType().GetMethod("WaitUntilOpenAsync")!.Invoke(gate, [state, logger, clock, stopping])!;

    [Fact]
    public async Task AWorkerSubscriber_WaitsUntilTheApplicationHasStarted()
    {
        using var host = new StartingHost();
        var states = new SubscriberStates(timeProvider: _clock);
        using var state = states.Add("nats", "worker", "jobs");
        var opens = WaitUntilOpenAsync(NewGate(host, states), state, new CollectingLogger(), _clock, CancellationToken.None);

        Assert.False(opens.IsCompleted);
        Assert.Equal(SubscriberCondition.Paused, state.Condition);
        host.Start();
        await opens.WaitAsync(HangGuard);

        // From here on it has to receive, and one that never does is noticed.
        Assert.Equal(SubscriberCondition.Starting, state.Condition);
    }

    [Fact]
    public async Task AWorkerSubscriber_DoesNotWait_WhereNobodySaysWhenTheApplicationHasStarted_OrTheApplicationWantsItSo()
    {
        using var host = new StartingHost();
        var early = new SubscriberStates(Options.Create(new AsyncResponseOptions { TakeJobsBeforeHostStarted = true }));

        await WaitUntilOpenAsync(NewGate(null, null), null, new CollectingLogger(), _clock, CancellationToken.None).WaitAsync(HangGuard);
        await WaitUntilOpenAsync(NewGate(host, early), null, new CollectingLogger(), _clock, CancellationToken.None).WaitAsync(HangGuard);
    }

    /// <summary>The start has failed: the host stops what it has started, and nothing may hold that up.</summary>
    [Fact]
    public async Task AWorkerSubscriber_ThatIsStoppedBeforeTheApplicationHasStarted_LetsGo()
    {
        using var host = new StartingHost();
        using var stopping = new CancellationTokenSource();
        var opens = WaitUntilOpenAsync(NewGate(host, null), null, new CollectingLogger(), _clock, stopping.Token);

        await stopping.CancelAsync();
        await opens.WaitAsync(HangGuard);
    }

    /// <summary>
    /// A hosted service that waits for a job in its own start would wait for ever. The log names the option that helps.
    /// </summary>
    [Fact]
    public async Task AStartThatTakesLong_IsExplained_Once()
    {
        using var host = new StartingHost();
        var logger = new CollectingLogger();
        var opens = WaitUntilOpenAsync(NewGate(host, null), null, logger, _clock, CancellationToken.None);

        await DurableFlowContextTestSupport.WaitForArmedTimerAsync(_clock, HangGuard);
        _clock.Advance(TimeSpan.FromSeconds(30));
        await logger.WaitForAsync("TakeJobsBeforeHostStarted");
        Assert.False(opens.IsCompleted);
        host.Start();
        await opens.WaitAsync(HangGuard);
    }

    // ------------------------------------------------------------------------------- a long failure

    /// <summary>A subscriber that is refused for good fails in no other way than in its log, so that turns into Error.</summary>
    [Fact]
    public async Task ASubscriberThatGoesOnFailing_IsAnErrorAfterThreeMinutes_AndAWarningAgainAfterItWorked()
    {
        var levels = new List<LogLevel>();
        var attempt = 0;
        var states = new SubscriberStates(timeProvider: _clock);
        using var state = states.Add("nats", "worker", "jobs");
        var run = Transport.GetType("AsyncResponse.Transports.SubscriberSupervisor", throwOnError: true)!.GetMethod("RunAsync", BindingFlags.Public | BindingFlags.Static)!;

        await ((Task)run.Invoke(
            null,
            [
                (Func<CancellationToken, Task>)(_ =>
                {
                    switch (++attempt)
                    {
                        case <= 3:
                            _clock.Advance(TimeSpan.FromMinutes(attempt == 3 ? 3 : 0.1));
                            throw new InvalidOperationException("refused");
                        case 4:
                            state.Receiving();
                            Assert.Equal(SubscriberCondition.Receiving, state.Condition);
                            _clock.Advance(TimeSpan.FromMinutes(10));
                            throw new InvalidOperationException("refused again");
                        default:
                            return Task.CompletedTask;
                    }
                }),
                CancellationToken.None,
                (Func<int, TimeSpan>)(_ => TimeSpan.Zero),
                (Action<LogLevel, Exception, TimeSpan>)((level, _, _) => levels.Add(level)),
                TimeSpan.FromMinutes(5),
                _clock,
                state
            ])!).WaitAsync(HangGuard);

        Assert.Equal([LogLevel.Warning, LogLevel.Warning, LogLevel.Error, LogLevel.Warning], levels);
        Assert.Equal(SubscriberCondition.Failing, state.Condition);
    }

    // ------------------------------------------------------------------------------- what others learn of it

    [Fact]
    public void TheStates_SayForHowLongASubscriberHasNotReceived()
    {
        var states = new SubscriberStates(timeProvider: _clock);
        using (var state = states.Add("aws_sqs", "worker", "jobs"))
        {
            Assert.Equal(SubscriberCondition.Starting, state.Condition);
            state.Receiving();
            _clock.Advance(TimeSpan.FromMinutes(1));
            state.Failed();
            _clock.Advance(TimeSpan.FromMinutes(2));
            state.Failed(); // still the same outage
            Assert.Equal(TimeSpan.FromMinutes(2), state.InThisConditionFor);
            Assert.Same(state, Assert.Single(states.All));

            state.GaveUp();
            state.Failed();
            state.Receiving();
            Assert.Equal(SubscriberCondition.GivenUp, state.Condition);
        }

        Assert.Empty(states.All);
    }

    [Fact]
    public void TheGauges_TellTheSubscribersOfOneTransportApartByRole()
    {
        var name = $"test-{Guid.NewGuid():N}";
        var states = new SubscriberStates(timeProvider: _clock);
        using var worker = states.Add(name, "worker", "jobs");
        using var second = states.Add(name, "worker", "jobs");
        using var response = states.Add(name, "response", "answers");
        using var paused = states.Add(name + "-paused", "worker", "jobs");
        worker.CountWaitingFlows = () => 3;
        second.CountWaitingFlows = () => 4;
        worker.Receiving();
        response.Receiving();
        paused.Paused();

        var measured = Measure();
        Assert.Equal(0, measured[("asyncresponse.subscriber.connected", name, "worker")]); // the second one has no answer yet
        Assert.Equal(1, measured[("asyncresponse.subscriber.connected", name, "response")]);
        Assert.Equal(7, measured[("asyncresponse.worker.waiting_flows", name, null)]);
        Assert.DoesNotContain(measured.Keys, key => key.Transport == name + "-paused" && key.Instrument == "asyncresponse.subscriber.connected");

        second.Receiving();
        Assert.Equal(1, Measure()[("asyncresponse.subscriber.connected", name, "worker")]);
    }

    private static Dictionary<(string Instrument, string? Transport, string? Role), int> Measure()
    {
        var measured = new Dictionary<(string, string?, string?), int>();
        using var listener = new MeterListener();
        listener.InstrumentPublished = static (instrument, listener) =>
        {
            if (instrument.Meter.Name == AsyncResponseDiagnostics.MeterName)
                listener.EnableMeasurementEvents(instrument);
        };
        listener.SetMeasurementEventCallback<int>((instrument, value, tags, _) =>
        {
            string? transport = null, role = null;
            foreach (var tag in tags)
            {
                if (tag.Key == "transport")
                    transport = tag.Value as string;
                if (tag.Key == "role")
                    role = tag.Value as string;
            }

            measured[(instrument.Name, transport, role)] = value;
        });
        listener.Start();
        listener.RecordObservableInstruments();
        return measured;
    }

    // ------------------------------------------------------------------------------- the mark of an outage

    /// <summary>
    /// SqlClient keeps the exception of a failed login and copies it for every other caller, data included. A mark in that
    /// data would be written while somebody else reads it.
    /// </summary>
    [Fact]
    public async Task AnExceptionThatOthersCopyMeanwhile_CanBeMarked()
    {
        using var unreachable = new SqlConnection("Server=tcp:127.0.0.1,1;Connect Timeout=1;Connect Retry Count=0;Pooling=false;Encrypt=false;User ID=x;Password=x");
        var login = await Assert.ThrowsAsync<SqlException>(() => unreachable.OpenAsync());
        login.Data["somebody else's"] = "note";
        var before = login.Data.Count;

        Assert.False(ChannelOutage.Mark(login));
        Assert.False(ChannelOutage.Mark(login));

        Assert.True(ChannelOutage.IsMarked(login));
        Assert.Equal(before, login.Data.Count);
        Assert.False(ChannelOutage.IsMarked(new InvalidOperationException()));
    }

    // ------------------------------------------------------------------------------- one clock at a stop

    /// <summary>
    /// The stop of a subscriber shares one budget among its steps. A settlement that asks what is left of it cannot count the
    /// same seconds a second time.
    /// </summary>
    [Fact]
    public async Task ASettlementAtAStop_GoesByTheBudgetOfTheStop()
    {
        var ends = _clock.GetUtcNow() + TimeSpan.FromSeconds(2);
        using var stopping = new CancellationTokenSource();
        await stopping.CancelAsync();
        var never = new TaskCompletionSource();
        var run = Transport.GetType("AsyncResponse.Transports.SettlementRetry", throwOnError: true)!.GetMethod("RunAsync", BindingFlags.Public | BindingFlags.Static)!;
        var settled = (Task)run.Invoke(
            null,
            [
                (Func<Task>)(() => never.Task),
                (Func<Exception, bool>)(static _ => true),
                TimeSpan.FromMinutes(1),
                TimeSpan.FromSeconds(5),
                "The settlement",
                stopping.Token,
                _clock,
                null,
                (Func<TimeSpan>)(() => ends - _clock.GetUtcNow())
            ])!;

        // At two seconds and not at the five it may take by itself.
        await _clock.AdvanceToTimerAsync(ends, "the settlement to wait for the end of the stop's budget");
        await Assert.ThrowsAsync<TimeoutException>(() => settled.EndsAsync());
    }

    /// <summary>An application that is still starting.</summary>
    private sealed class StartingHost : IHostApplicationLifetime, IDisposable
    {
        private readonly CancellationTokenSource _started = new();

        public CancellationToken ApplicationStarted => _started.Token;
        public CancellationToken ApplicationStopping => CancellationToken.None;
        public CancellationToken ApplicationStopped => CancellationToken.None;

        public void Start() => _started.Cancel();
        public void StopApplication() { }
        public void Dispose() => _started.Dispose();
    }
}
