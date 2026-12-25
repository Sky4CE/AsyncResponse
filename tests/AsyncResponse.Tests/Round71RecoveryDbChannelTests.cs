using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;
using Moq;
using Xunit;

namespace AsyncResponse.Tests;

public sealed partial class DbChannelSharedCoverageTests
{
    /// <summary>What the database channels keep of a response that no recovery callback takes. Nested only to reach the shared harness.</summary>
    public sealed class Round71RecoveryDbChannelTests
    {
        private static readonly TimeSpan LongPoll = TimeSpan.FromSeconds(30);
        private static readonly TimeSpan HangGuard = TimeSpan.FromSeconds(30);

        public interface IStage
        {
            Task GoOnAsync();
        }

        /// <summary>Reports to the id that it was called for.</summary>
        private sealed class Stage(IAsyncResponsePublisher publisher, bool exception) : IStage
        {
            public int Calls;

            public Task GoOnAsync()
            {
                Interlocked.Increment(ref Calls);
                return exception
                    ? publisher.SetException(new InvalidOperationException("the second stage has failed"), "corr")
                    : publisher.SetResponse(new OperationResult { Status = OperationStatus.Running, Message = "the second stage has begun" }, "corr");
            }
        }

        /// <summary>
        /// Whoever waited is gone, and the callback runs in the place of that wait. Stored in the message table, its own report would be the
        /// answer to the next wait on the id, which the callback may begin itself.
        /// </summary>
        [Theory]
        [InlineData(Provider.PostgreSql, false)]
        [InlineData(Provider.PostgreSql, true)]
        [InlineData(Provider.SqlServer, false)]
        public async Task WhatACallbackPublishesToItsOwnId_IsNotKeptForALaterWait(Provider provider, bool exception)
        {
            await using var fixture = GapFixture.Create(provider, LongPoll);
            var harness = fixture.Harness;
            var publisher = (IAsyncResponsePublisher)harness.Channel;
            var stage = new Stage(publisher, exception);
            await using var services = new ServiceCollection().AddSingleton<IStage>(stage).BuildServiceProvider();
            harness.SetChannelField(
                "_lostSubscriberDispatcher",
                new LostSubscriberCallbackDispatcher(services.GetRequiredService<IServiceScopeFactory>(), new AsyncResponseContextPropagation([]), NullLogger.Instance));
            var goOn = new ReflectionCallDto { ServiceInterfaceFullName = typeof(IStage).FullName!, MethodName = nameof(IStage.GoOnAsync), Params = [] };
            harness.RecoveryState
                .Setup(store => store.GetAllAsync(It.IsAny<string>(), It.IsAny<CancellationToken>()))
                .ReturnsAsync(
                [
                    new RecoveryState
                    {
                        CorrelationId = "corr",
                        RegistrationId = Guid.NewGuid(),
                        RegisteredAtUtc = DateTime.UtcNow,
                        PayloadTypeFullName = typeof(OperationResult).FullName,
                        ResumeCallback = goOn,
                        FailureCallback = goOn
                    }
                ]);

            await publisher.SetResponse(new OperationResult { Status = OperationStatus.Completed, Message = "the first stage is done" }, "corr").WaitAsync(HangGuard);

            Assert.Equal(1, stage.Calls);
            Assert.Empty(fixture.Store!.StoredEnvelopes);
        }
    }
}
