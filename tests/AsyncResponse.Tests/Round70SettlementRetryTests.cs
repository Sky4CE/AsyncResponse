using AsyncResponse.Testing;
using System.Reflection;
using Xunit;

namespace AsyncResponse.Tests;

/// <summary>
/// How long a finished job's acknowledgement is repeated. The helper is compiled into each transport that uses
/// it; one copy stands for all.
/// </summary>
public sealed class Round70SettlementRetryTests
{
    private static readonly TimeSpan HangGuard = TimeSpan.FromSeconds(30);

    private static readonly MethodInfo Run = typeof(AsyncResponse.Transports.Redis.RedisAsyncResponseTransportOptions).Assembly
        .GetType("AsyncResponse.Transports.SettlementRetry", throwOnError: true)!
        .GetMethod("RunAsync", BindingFlags.Public | BindingFlags.Static)!;

    private readonly VirtualTimeProvider _clock = new();
    private readonly List<TimeSpan> _told = [];

    private Task RetryAsync(Func<Task> settle, TimeSpan budget, TimeSpan stopBudget, CancellationToken stopping = default)
        => (Task)Run.Invoke(null,
        [
            settle,
            (Func<Exception, bool>)(static ex => ex is TimeoutException),
            budget,
            stopBudget,
            "The settlement",
            stopping,
            _clock,
            (Action<Exception, TimeSpan>)((_, failing) => _told.Add(failing)),
            null
        ])!;

    /// <summary>Moves the clock in small steps until <paramref name="task"/> has ended, and returns how far it went.</summary>
    private async Task<TimeSpan> WalkAsync(Task task)
    {
        var start = _clock.GetUtcNow();
        using var guard = new CancellationTokenSource(HangGuard);
        while (!task.IsCompleted)
        {
            guard.Token.ThrowIfCancellationRequested();
            _clock.Advance(TimeSpan.FromMilliseconds(50));
            await Task.Delay(1, guard.Token);
        }

        return _clock.GetUtcNow() - start;
    }

    [Fact]
    public async Task ASettlementThatDoesNotGetThrough_IsRepeatedUntilItDoes()
    {
        var tries = 0;
        var settled = RetryAsync(() => ++tries < 4 ? Task.FromException(new TimeoutException()) : Task.CompletedTask, TimeSpan.FromSeconds(30), TimeSpan.FromSeconds(5));
        await WalkAsync(settled);
        await settled;
        Assert.Equal(4, tries);
        Assert.Empty(_told);
    }

    [Fact]
    public async Task AFailureThatRepeatingCannotHelp_IsThrownAtOnce()
    {
        var tries = 0;
        await Assert.ThrowsAsync<InvalidOperationException>(() => RetryAsync(
            () => Task.FromException(new InvalidOperationException((++tries).ToString())), TimeSpan.FromSeconds(30), TimeSpan.FromSeconds(5)).WaitAsync(HangGuard));
        Assert.Equal(1, tries);
    }

    [Fact]
    public async Task WhenTheHoldIsUsedUp_TheLastFailureIsThrown_AndTheOperatorHasBeenTold()
    {
        var settled = RetryAsync(() => Task.FromException(new TimeoutException("away")), TimeSpan.FromSeconds(12), TimeSpan.FromSeconds(4));
        var took = await WalkAsync(settled);
        Assert.Equal("away", (await Assert.ThrowsAsync<TimeoutException>(() => settled)).Message);
        Assert.InRange(took, TimeSpan.FromSeconds(10), TimeSpan.FromSeconds(12.1));
        Assert.InRange(Assert.Single(_told), TimeSpan.FromSeconds(5), TimeSpan.FromSeconds(6.1));
    }

    [Fact]
    public async Task ATryWithoutAnAnswer_IsWaitedForWhileTheSubscriberRuns_AndGivenUpWithTheStopsBudget()
    {
        using var stopping = new CancellationTokenSource();
        var settled = RetryAsync(() => new TaskCompletionSource().Task, TimeSpan.FromSeconds(30), TimeSpan.FromSeconds(5), stopping.Token);
        _clock.Advance(TimeSpan.FromSeconds(2));
        await Task.Delay(20, TestContext.Current.CancellationToken);
        Assert.False(settled.IsCompleted);

        await stopping.CancelAsync();
        var took = await WalkAsync(settled);
        Assert.Contains("The settlement did not finish", (await Assert.ThrowsAsync<TimeoutException>(() => settled)).Message);
        Assert.InRange(took, TimeSpan.FromSeconds(2.5), TimeSpan.FromSeconds(3.6));
    }
}
