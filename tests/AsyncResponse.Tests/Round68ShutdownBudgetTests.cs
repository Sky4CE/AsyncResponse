using AsyncResponse.Transports.AzureServiceBus;
using AsyncResponse.Transports.GooglePubSub;
using AsyncResponse.Transports.SQS;
using Xunit;

namespace AsyncResponse.Tests;

/// <summary>
/// Round 68: SQS, Azure Service Bus and Google Pub/Sub get the rule the other broker and database
/// transports already had. The worker and response subscribers are two hosted services the host
/// stops one after the other inside one budget, so with both roles in early ACK their stop paths
/// must fit it together. Validated alone, two default 20 s drains passed against 30 s and the
/// second was cut off with already-ACKed jobs still queued — lost, because a message these brokers
/// have forgotten cannot be dead-lettered.
/// </summary>
public sealed class Round68ShutdownBudgetTests
{
    public enum Broker
    {
        Sqs,
        AzureServiceBus,
        GooglePubSub
    }

    public static TheoryData<Broker, bool> BrokersAndRoles()
    {
        var data = new TheoryData<Broker, bool>();
        foreach (var broker in Enum.GetValues<Broker>())
        {
            data.Add(broker, true);
            data.Add(broker, false);
        }

        return data;
    }

    [Theory]
    [MemberData(nameof(BrokersAndRoles))]
    public void BothRolesEarlyAck_TheirStopPathsAreSummedAgainstTheHostBudget(Broker broker, bool validateWorker)
    {
        // The documented two-argument opt-in on both roles, everything else at its default.
        var ex = Assert.Throws<InvalidOperationException>(
            () => Validate(broker, validateWorker, workerDrain: 20, responseDrain: 20, shutdown: 5));

        // Two drains and one ShutdownTimeout per role: 2 × (20 s + 5 s).
        Assert.Contains("00:00:50", ex.Message, StringComparison.Ordinal);
        Assert.Contains("WorkerSubscriber.BackgroundDrainTimeout", ex.Message, StringComparison.Ordinal);
        Assert.Contains("ResponseSubscriber.BackgroundDrainTimeout", ex.Message, StringComparison.Ordinal);
    }

    [Theory]
    [MemberData(nameof(BrokersAndRoles))]
    public void BothRolesEarlyAck_FittingTheBudgetTogether_IsAccepted(Broker broker, bool validateWorker)
        => Validate(broker, validateWorker, workerDrain: 10, responseDrain: 10, shutdown: 5);

    [Theory]
    [MemberData(nameof(BrokersAndRoles))]
    public void OneRoleEarlyAck_IsNotChargedForTheOther(Broker broker, bool validateWorker)
        => Validate(
            broker,
            validateWorker,
            workerDrain: validateWorker ? 25 : null,
            responseDrain: validateWorker ? null : 25,
            shutdown: 5);

    /// <summary>
    /// The other role's drain is range-checked before it is summed, so the error names the option
    /// that is out of range instead of an overflow or a nonsensical total.
    /// </summary>
    [Theory]
    [MemberData(nameof(BrokersAndRoles))]
    public void BothRolesEarlyAck_AnUnusableDrainOnTheOtherRole_IsNamed(Broker broker, bool validateWorker)
    {
        var ex = Assert.Throws<InvalidOperationException>(() => Validate(
            broker,
            validateWorker,
            workerDrain: validateWorker ? 5 : 0,
            responseDrain: validateWorker ? 0 : 5,
            shutdown: 5));

        Assert.Contains(
            validateWorker ? "ResponseSubscriber.BackgroundDrainTimeout" : "WorkerSubscriber.BackgroundDrainTimeout",
            ex.Message,
            StringComparison.Ordinal);
    }

    /// <summary>A <c>null</c> drain leaves that role on its default ack-after-handler mode.</summary>
    private static void Validate(Broker broker, bool validateWorker, int? workerDrain, int? responseDrain, int shutdown)
    {
        var host = TimeSpan.FromSeconds(30);
        var shutdownTimeout = TimeSpan.FromSeconds(shutdown);
        switch (broker)
        {
            case Broker.Sqs:
            {
                var options = new SqsAsyncResponseOptions { HostShutdownTimeout = host, ShutdownTimeout = shutdownTimeout };
                if (workerDrain is { } worker)
                    options.WorkerSubscriber.UseAckAfterEnqueue(4, 100).BackgroundDrainTimeout = TimeSpan.FromSeconds(worker);
                if (responseDrain is { } response)
                    options.ResponseSubscriber.UseAckAfterEnqueue(4, 100).BackgroundDrainTimeout = TimeSpan.FromSeconds(response);
                SqsMessageDispatcher.ValidateOptions(
                    options,
                    validateWorker ? options.WorkerSubscriber : options.ResponseSubscriber,
                    validateWorker ? SqsSubscriberRole.Worker : SqsSubscriberRole.ResponseIngress);
                break;
            }

            case Broker.AzureServiceBus:
            {
                var options = new AzureServiceBusAsyncResponseOptions { HostShutdownTimeout = host, ShutdownTimeout = shutdownTimeout };
                if (workerDrain is { } worker)
                    options.WorkerSubscriber.UseAckAfterEnqueue(4, 100).BackgroundDrainTimeout = TimeSpan.FromSeconds(worker);
                if (responseDrain is { } response)
                    options.ResponseSubscriber.UseAckAfterEnqueue(4, 100).BackgroundDrainTimeout = TimeSpan.FromSeconds(response);
                AzureServiceBusMessageDispatcher.ValidateOptions(
                    options,
                    validateWorker ? options.WorkerSubscriber : options.ResponseSubscriber,
                    validateWorker ? AzureServiceBusSubscriberRole.Worker : AzureServiceBusSubscriberRole.ResponseIngress);
                break;
            }

            default:
            {
                var options = new GooglePubSubAsyncResponseOptions
                {
                    ProjectId = "project-a",
                    WorkerTopicId = "jobs",
                    WorkerSubscriptionId = "jobs-sub",
                    ResponseTopicId = "responses",
                    ResponseSubscriptionId = "responses-sub",
                    HostShutdownTimeout = host,
                    ShutdownTimeout = shutdownTimeout
                };
                if (workerDrain is { } worker)
                    options.WorkerSubscriber.UseAckAfterEnqueue(4, 100).BackgroundDrainTimeout = TimeSpan.FromSeconds(worker);
                if (responseDrain is { } response)
                    options.ResponseSubscriber.UseAckAfterEnqueue(4, 100).BackgroundDrainTimeout = TimeSpan.FromSeconds(response);
                GooglePubSubMessageDispatcher.ValidateOptions(
                    options,
                    validateWorker ? options.WorkerSubscriber : options.ResponseSubscriber,
                    validateWorker ? GooglePubSubSubscriberRole.Worker : GooglePubSubSubscriberRole.ResponseIngress);
                break;
            }
        }
    }
}
