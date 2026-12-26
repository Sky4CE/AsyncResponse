using System.Net;
using Amazon.Runtime;
using Amazon.SQS;
using AsyncResponse.Testing;
using AsyncResponse.Transports.SQS;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Xunit;
using static AsyncResponse.Tests.VirtualClockSteps;
using Script = AsyncResponse.Tests.Round70FlowEngineTests.Script;
using ScriptedFlow = AsyncResponse.Tests.Round70FlowEngineTests.ScriptedFlow;

namespace AsyncResponse.Tests;

/// <summary>
/// Durable flows over an SQS queue whose messages nobody renews, which is the default: while a flow waits or works, its
/// message comes again and again. For as long as the flow gets on, that must never cost it its wake-up. And one that gets no
/// further has to come to the limit of the queue all the same.
/// </summary>
public sealed class Round70FlowQueueTests
{
    private static readonly TimeSpan HangGuard = TimeSpan.FromSeconds(30);

    private const string FlowId = "r70-queue";

    /// <summary>
    /// The remote system never answers. By the time the step has timed out, the message of that execution is gone: a look
    /// at the waiting flow has put another in its place. So the time-out itself can count nowhere but in the ledger.
    /// </summary>
    [Fact]
    public async Task AStepThatNobodyEverAnswers_ComesToTheLimitOfItsQueue()
    {
        var requests = 0;
        await using var hosts = new Hosts(flow => flow.AwaitStepAsync<OperationResult>("ask", _ =>
        {
            Interlocked.Increment(ref requests);
            return Task.CompletedTask;
        }, timeout: TimeSpan.FromMinutes(2)));
        await hosts.StartAsync("workers");

        for (var minute = 0; minute < 120 && hosts.Queue.DeadLetters == 0; minute++)
            await hosts.AdvanceAsync(TimeSpan.FromMinutes(1));

        Assert.True(hosts.Queue.DeadLetters == 1, $"{requests} requests in two hours, and no message was received more than {hosts.Queue.MostReceives} times");
        await hosts.AdvanceAsync(TimeSpan.FromMinutes(10));
        Assert.InRange(Volatile.Read(ref requests), 5, 9);
        Assert.Equal(0, hosts.Queue.Left);
    }

    /// <summary>
    /// A flow of local steps, six of which fail once. Each execution gets further than the one before, so the run is in good
    /// health, and the last step keeps it at work for half an hour. Another host looks at its message meanwhile, again and
    /// again, and the message is still there after that.
    /// </summary>
    [Fact]
    public async Task ARunThatIsAtWork_KeepsItsMessage_HoweverManyAttemptsItHasBehindIt()
    {
        var failed = new HashSet<int>();
        var worksOnTheLast = false;
        Hosts hosts = null!;
        await using var _ = hosts = new Hosts(async flow =>
        {
            for (var part = 0; part <= 7; part++)
            {
                await flow.StepAsync($"part-{part}", async () =>
                {
                    Volatile.Write(ref worksOnTheLast, part == 7);
                    await hosts.WorkAsync(TimeSpan.FromMinutes(part == 7 ? 30 : 1));
                    if (part is > 0 and < 7 && failed.Add(part))
                        throw new IOException($"part {part} has failed");
                });
            }
        });
        await hosts.StartAsync("workers", hosts: 2);
        for (var minute = 0; minute < 60 && !Volatile.Read(ref worksOnTheLast); minute++)
            await hosts.AdvanceAsync(TimeSpan.FromMinutes(1));
        Assert.Equal((6, 7), (failed.Count, (await hosts.LedgerAsync()).Attempts));
        var looks = hosts.Queue.Takes;

        await hosts.AdvanceAsync(TimeSpan.FromMinutes(25));

        Assert.Equal((0, 1), (hosts.Queue.DeadLetters, hosts.Queue.Left));
        Assert.True(hosts.Queue.Takes - looks >= 10, $"the message came only {hosts.Queue.Takes - looks} times");
        Assert.InRange(hosts.Queue.MostReceives, 1, 2);
        await hosts.AdvanceAsync(TimeSpan.FromMinutes(10));
        Assert.Equal(FlowRunStatus.Succeeded, (await hosts.LedgerAsync()).Status);
        Assert.Equal(0, hosts.Queue.Left);
    }

    /// <summary>
    /// A FIFO queue takes no delay, and the process the flow waits in cannot take its message back. So each look at the flow
    /// from another process costs a receive, and the wake-up of a flow in good health would be with the dead letters after a
    /// few minutes.
    /// </summary>
    [Fact]
    public async Task OnAFifoQueue_TheMessageOfAWaitingFlow_IsNeverReceivedAThirdTime()
    {
        var requests = 0;
        await using var hosts = new Hosts(flow => flow.AwaitStepAsync<OperationResult>("ask", _ =>
        {
            Interlocked.Increment(ref requests);
            return Task.CompletedTask;
        }, timeout: TimeSpan.FromDays(1)));
        await hosts.StartAsync("workers.fifo", hosts: 2);

        await hosts.AdvanceAsync(TimeSpan.FromMinutes(30));

        Assert.Equal((2, 0, 1), (hosts.Queue.MostReceives, hosts.Queue.DeadLetters, hosts.Queue.Left));
        Assert.Equal((FlowRunStatus.Running, 1, 1), ((await hosts.LedgerAsync()).Status, (await hosts.LedgerAsync()).Attempts, requests));
    }

    // ---------------------------------------------------------------------------------------------
    // Support.

    /// <summary>
    /// Hosts that share one queue and the ledger of one run. It is known how many jobs they handle, and how many of those
    /// only wait, so the clock moves on when nobody is at work any more.
    /// </summary>
    internal sealed class Hosts : IDurableFlowExecutionObserver, IInProcessTimerParkObserver, IAsyncDisposable
    {
        private readonly List<ServiceProvider> _hosts = [];
        private readonly Func<IDurableFlowContext, Task> _flow;
        private readonly InMemoryFlowStateStore _ledgers;
        private int _handled;
        private int _handling;
        private int _waiting;

        public Hosts(Func<IDurableFlowContext, Task> flow)
        {
            _flow = flow;
            _ledgers = new InMemoryFlowStateStore(Clock);
            Queue = new LapsingQueue(Clock);
        }

        public InMemoryFlowStateStore Ledgers => _ledgers;

        /// <summary>What each host has in its container.</summary>
        public IReadOnlyList<IServiceProvider> Services => _hosts;

        public VirtualTimeProvider Clock { get; } = new();

        public LapsingQueue Queue { get; }

        public async Task<FlowState> LedgerAsync(string flowId = FlowId) => (await _ledgers.LoadAsync(flowId))!;

        public async Task StartAsync(string queue, int hosts = 1, params string[] flowIds)
        {
            for (var host = 0; host < hosts; host++)
                await StartHostAsync(queue);
            foreach (var flowId in flowIds is [] ? [FlowId] : flowIds)
                await _hosts[0].GetRequiredService<IDurableFlows>().StartAsync<ScriptedFlow, string>("input", flowId);
            await UntilNobodyWorksAsync();
        }

        private async Task StartHostAsync(string queue)
        {
            var services = new ServiceCollection();
            services.AddLogging();
            services.AddSingleton<TimeProvider>(Clock).AddSingleton<ISqsClient>(Queue).AddSingleton<IDurableFlowExecutionObserver>(this);
            services.AddSingleton(new Script { Body = _flow });
            services.AddSingleton<IAsyncResponseIngress>(provider => new CountingIngress(this, AsyncResponseIngress.Create(provider)));
            services.AddAsyncResponse()
                .WithInMemoryChannel()
                .WithSqsTransport(options => options.WorkerQueue = queue)
                .WithInMemoryDurableFlows()
                .WithDurableFlow<ScriptedFlow, string>();
            services.AddSingleton<IFlowStateStore>(_ledgers);
            var host = services.BuildServiceProvider();
            _hosts.Add(host);
            foreach (var service in host.GetServices<IHostedService>())
            {
                if (service is SqsSubscriberService subscriber)
                    subscriber.Clock = Clock;
                await service.StartAsync(CancellationToken.None);
            }
        }

        /// <summary>For a flow: its own code is at work for so long.</summary>
        public async Task WorkAsync(TimeSpan time)
        {
            var done = Task.Delay(time, Clock);
            Interlocked.Increment(ref _waiting);
            await done;
            Interlocked.Decrement(ref _waiting);
        }

        public async Task AdvanceAsync(TimeSpan time, TimeSpan? step = null)
        {
            var stride = step ?? TimeSpan.FromSeconds(5);
            for (var passed = TimeSpan.Zero; passed < time; passed += stride)
            {
                Clock.Advance(stride);
                await Task.Delay(1); // for whoever was woken just now
                await UntilNobodyWorksAsync();
            }
        }

        private Task UntilNobodyWorksAsync() => UntilAsync(
            () => !Queue.HasVisible
                && Queue.Takes == Volatile.Read(ref _handled)
                && Volatile.Read(ref _handling) == Volatile.Read(ref _waiting) + _hosts.Sum(static host => ((DurableFlowExecutor)host.GetRequiredService<IDurableFlowExecutor>()).LeaseContentionWaits),
            () => $"somebody is still at work: visible {Queue.HasVisible}, taken {Queue.Takes}, handled {_handled}, in hand {_handling}, of those waiting {_waiting}");

        ValueTask IDurableFlowExecutionObserver.OnStepWaitingAsync(DurableFlowStepEvent step)
        {
            // A timer suspends the run here: nobody waits for it in hand.
            if (step.Kind is DurableFlowStepKind.Awaited)
                Interlocked.Increment(ref _waiting);
            return default;
        }

        void IInProcessTimerParkObserver.OnAwaitedStepWaitEnded(string flowId, string stepName) => Interlocked.Decrement(ref _waiting);

        void IInProcessTimerParkObserver.OnTimerParkedInProcess(string flowId, string stepName, DateTime waitEndsAtUtc)
        {
        }

        public async ValueTask DisposeAsync()
        {
            foreach (var host in _hosts)
                await host.DisposeAsync().AsTask().WaitAsync(HangGuard);
        }

        private sealed class CountingIngress(Hosts hosts, IAsyncResponseIngress inner) : IAsyncResponseIngress
        {
            public Task HandleResponseMessageAsync(string messageJson, string? correlationId) => inner.HandleResponseMessageAsync(messageJson, correlationId);

            public async Task HandleWorkerMessageAsync(string messageJson)
            {
                Interlocked.Increment(ref hosts._handling);
                Interlocked.Increment(ref hosts._handled);
                try
                {
                    await inner.HandleWorkerMessageAsync(messageJson);
                }
                finally
                {
                    Interlocked.Decrement(ref hosts._handling);
                }
            }
        }
    }

    /// <summary>
    /// The worker queue. A message that was received is visible again after 30 seconds, or after what the receiver has set;
    /// only the receipt of its latest receive settles it; and after five receives it goes to the dead letters.
    /// </summary>
    internal sealed class LapsingQueue(VirtualTimeProvider clock) : ISqsClient
    {
        private const int MaxReceives = 5;
        private static readonly TimeSpan Visibility = TimeSpan.FromSeconds(30);

        private sealed class Message(SqsOutboundMessage sent, DateTimeOffset visibleAt)
        {
            public SqsOutboundMessage Sent => sent;

            public DateTimeOffset VisibleAt { get; set; } = visibleAt;

            public int Receives { get; set; }
        }

        private readonly List<Message> _messages = [];
        private TaskCompletionSource _changed = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public int DeadLetters { get; private set; }

        public int MostReceives { get; private set; }

        public int Takes { get; private set; }

        /// <summary>
        /// For so many receives, one of them must not be deleted any more, however often that is tried; zero for none. Never the last
        /// one a message has: by an unlucky order it could hit the same message every time, and make a dead letter of it.
        /// </summary>
        public int KeepsOneIn { get; set; }

        /// <summary>How many messages there are of one flow.</summary>
        public int CountOf(string flowId)
        {
            lock (_messages)
                return _messages.Count(message => message.Sent.Body.Contains($"\"{flowId}\"", StringComparison.Ordinal));
        }

        public int Left
        {
            get
            {
                lock (_messages)
                    return _messages.Count;
            }
        }

        public bool HasVisible
        {
            get
            {
                lock (_messages)
                    return _messages.Exists(IsAvailable);
            }
        }

        /// <summary>On a FIFO queue nobody gets a message as long as there is an earlier one of its group.</summary>
        private bool IsAvailable(Message message)
            => message.VisibleAt <= clock.GetUtcNow()
                && (message.Sent.MessageGroupId is not { } group || _messages.Find(other => other.Sent.MessageGroupId == group) == message);

        public Task<string> GetQueueUrlAsync(string queueName, CancellationToken cancellationToken = default) => Task.FromResult(queueName);

        public Task<string> CreateQueueAsync(string queueName, IReadOnlyDictionary<string, string> attributes, CancellationToken cancellationToken = default)
            => throw new NotSupportedException();

        public Task<string> GetQueueArnAsync(string queueUrl, CancellationToken cancellationToken = default) => throw new NotSupportedException();

        public Task<string?> GetRedrivePolicyAsync(string queueUrl, CancellationToken cancellationToken = default)
            => Task.FromResult<string?>($$"""{"maxReceiveCount":{{MaxReceives}}}""");

        public Task SetQueueAttributesAsync(string queueUrl, IReadOnlyDictionary<string, string> attributes, CancellationToken cancellationToken = default)
            => throw new NotSupportedException();

        public Task<string> SendMessageAsync(SqsOutboundMessage message, CancellationToken cancellationToken = default)
        {
            var delay = TimeSpan.FromSeconds(message.DelaySeconds ?? 0);
            lock (_messages)
                _messages.Add(new Message(message, clock.GetUtcNow() + delay));
            _ = TellAsync(delay);
            return Task.FromResult(Guid.NewGuid().ToString("N"));
        }

        /// <summary>Has whoever waits for a message look again, once this time has passed.</summary>
        private async Task TellAsync(TimeSpan wait)
        {
            if (wait > TimeSpan.Zero)
                await Task.Delay(wait, clock);
            Interlocked.Exchange(ref _changed, new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously)).TrySetResult();
        }

        public async Task<IReadOnlyList<SqsTransportDelivery>> ReceiveMessagesAsync(SqsReceiveRequest request, CancellationToken cancellationToken = default)
        {
            while (true)
            {
                var changed = Volatile.Read(ref _changed).Task;
                if (request.QueueUrl.StartsWith("workers", StringComparison.Ordinal) && Take(request.QueueUrl) is { } delivery)
                    return [delivery];

                // It looks again by itself as well. The clock may move on between the moment at which a message is given its time and
                // the one at which the timer for that is set. That one is late then, and the clock stands still until somebody has
                // taken the message.
                await Task.WhenAny(changed, Task.Delay(10, cancellationToken));
                cancellationToken.ThrowIfCancellationRequested();
            }
        }

        private SqsTransportDelivery? Take(string queue)
        {
            lock (_messages)
            {
                while (_messages.Find(IsAvailable) is { } message)
                {
                    if (message.Receives == MaxReceives)
                    {
                        _messages.Remove(message);
                        DeadLetters++;
                        continue;
                    }

                    Takes++;
                    var receipt = ++message.Receives;
                    var isKept = KeepsOneIn > 0 && Takes % KeepsOneIn == 0 && receipt < MaxReceives;
                    MostReceives = Math.Max(MostReceives, receipt);
                    message.VisibleAt = clock.GetUtcNow() + Visibility;
                    _ = TellAsync(Visibility);
                    return new SqsTransportDelivery(
                        queue,
                        message.Sent.Body,
                        MessageId: $"{message.GetHashCode()}",
                        ReceiptHandle: $"{message.GetHashCode()}/{receipt}",
                        ReceiveCount: receipt,
                        new Dictionary<string, string>(),
                        () =>
                        {
                            if (isKept)
                                throw new AmazonSQSException("not allowed to delete", ErrorType.Sender, "AccessDenied", "request", HttpStatusCode.Forbidden);
                            Settle(message, receipt, () => _messages.Remove(message));
                            return ValueTask.CompletedTask;
                        },
                        (visibility, cancellationToken) =>
                        {
                            Settle(message, receipt, () => message.VisibleAt = clock.GetUtcNow() + visibility);
                            _ = TellAsync(visibility);
                            return ValueTask.CompletedTask;
                        });
                }

                return null;
            }
        }

        private void Settle(Message message, int receipt, Action settle)
        {
            lock (_messages)
            {
                if (message.Receives == receipt)
                    settle();
            }

            // The next one of its group may be available now.
            _ = TellAsync(TimeSpan.Zero);
        }

        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }
}
