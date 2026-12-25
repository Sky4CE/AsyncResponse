namespace AsyncResponse.Transports.AzureServiceBus;

internal static class AzureServiceBusOptionsValidator
{
    /// <summary>The longest peek lock Service Bus grants (the entity's <c>LockDuration</c> maximum).</summary>
    internal static readonly TimeSpan MaxLockDuration = TimeSpan.FromMinutes(5);

    public static void ValidateCommon(AzureServiceBusAsyncResponseOptions options)
    {
        Required(options.WorkerQueue, nameof(options.WorkerQueue));
        Required(options.ResponseQueue, nameof(options.ResponseQueue));
        Required(options.CorrelationIdProperty, nameof(options.CorrelationIdProperty));
        Required(options.DefaultReplyTargetName, nameof(options.DefaultReplyTargetName));

        // Service Bus entity names are case-insensitive: "Jobs" and "jobs" are ONE queue, and
        // an ordinal comparison would let both subscribers read the same entity.
        if (StringComparer.OrdinalIgnoreCase.Equals(options.WorkerQueue, options.ResponseQueue))
        {
            throw new InvalidOperationException(
                $"{nameof(AzureServiceBusAsyncResponseOptions)}.{nameof(options.WorkerQueue)} and " +
                $"{nameof(options.ResponseQueue)} must be distinct so worker and response subscribers do not consume each other's messages.");
        }

        if (options.MaxMessagesPerReceive <= 0)
            throw new InvalidOperationException($"{nameof(AzureServiceBusAsyncResponseOptions)}.{nameof(options.MaxMessagesPerReceive)} must be positive.");
        if (options.PublishMaxAttempts <= 0)
            throw new InvalidOperationException($"{nameof(AzureServiceBusAsyncResponseOptions)}.{nameof(options.PublishMaxAttempts)} must be positive.");

        // All of these arm timers: ReceiveWaitTime inside the SDK's receive call, the retry
        // delays via Task.Delay, and ShutdownTimeout as a CancellationTokenSource budget.
        AsyncResponseChannelOptions.EnsureTimerBacked(options.ReceiveWaitTime, nameof(AzureServiceBusAsyncResponseOptions), nameof(options.ReceiveWaitTime));
        AsyncResponseChannelOptions.EnsureTimerBacked(options.PublishRetryBaseDelay, nameof(AzureServiceBusAsyncResponseOptions), nameof(options.PublishRetryBaseDelay));
        AsyncResponseChannelOptions.EnsureTimerBacked(options.PublishRetryMaxDelay, nameof(AzureServiceBusAsyncResponseOptions), nameof(options.PublishRetryMaxDelay));
        AsyncResponseChannelOptions.EnsureTimerBacked(options.SubscriberRetryBaseDelay, nameof(AzureServiceBusAsyncResponseOptions), nameof(options.SubscriberRetryBaseDelay));
        AsyncResponseChannelOptions.EnsureTimerBacked(options.SubscriberRetryMaxDelay, nameof(AzureServiceBusAsyncResponseOptions), nameof(options.SubscriberRetryMaxDelay));
        AsyncResponseChannelOptions.EnsureTimerBacked(options.ShutdownTimeout, nameof(AzureServiceBusAsyncResponseOptions), nameof(options.ShutdownTimeout));

        if (options.PublishRetryBaseDelay > options.PublishRetryMaxDelay)
            throw new InvalidOperationException($"{nameof(AzureServiceBusAsyncResponseOptions)}.{nameof(options.PublishRetryBaseDelay)} cannot exceed {nameof(options.PublishRetryMaxDelay)}.");
        if (options.SubscriberRetryBaseDelay > options.SubscriberRetryMaxDelay)
            throw new InvalidOperationException($"{nameof(AzureServiceBusAsyncResponseOptions)}.{nameof(options.SubscriberRetryBaseDelay)} cannot exceed {nameof(options.SubscriberRetryMaxDelay)}.");
    }

    public static void ValidateSubscriber(
        AzureServiceBusAsyncResponseOptions transportOptions,
        AzureServiceBusSubscriberOptions subscriberOptions,
        AzureServiceBusSubscriberRole role)
    {
        var optionPath = role is AzureServiceBusSubscriberRole.Worker
            ? $"{nameof(AzureServiceBusAsyncResponseOptions)}.{nameof(AzureServiceBusAsyncResponseOptions.WorkerSubscriber)}"
            : $"{nameof(AzureServiceBusAsyncResponseOptions)}.{nameof(AzureServiceBusAsyncResponseOptions.ResponseSubscriber)}";

        if (subscriberOptions.MaxConcurrency < 1)
            throw new InvalidOperationException($"{optionPath}.{nameof(AzureServiceBusSubscriberOptions.MaxConcurrency)} must be at least 1.");
        if (subscriberOptions.MaxWaitingJobs < 0)
            throw new InvalidOperationException($"{optionPath}.{nameof(AzureServiceBusSubscriberOptions.MaxWaitingJobs)} cannot be negative.");
        if (subscriberOptions.MaxDeliveryAttempts < 0)
            throw new InvalidOperationException($"{optionPath}.{nameof(AzureServiceBusSubscriberOptions.MaxDeliveryAttempts)} cannot be negative.");
        if (subscriberOptions.PrefetchCount < 0)
            throw new InvalidOperationException($"{optionPath}.{nameof(AzureServiceBusSubscriberOptions.PrefetchCount)} cannot be negative.");

        // The failed message waits under its own lock, and no Service Bus lock lasts longer than
        // LockDuration's 5-minute maximum. The entity's real one is not known here; at run time the
        // wait ends before it does.
        if (subscriberOptions.RedeliveryDelay < TimeSpan.Zero || subscriberOptions.RedeliveryDelay >= MaxLockDuration)
        {
            throw new InvalidOperationException(
                $"{optionPath}.{nameof(AzureServiceBusSubscriberOptions.RedeliveryDelay)} ({subscriberOptions.RedeliveryDelay}) must be at least zero and shorter than " +
                $"{MaxLockDuration.TotalMinutes:0} minutes, the maximum Service Bus LockDuration: a failed message waits for its retry under its lock.");
        }

        if (subscriberOptions.LockRenewalInterval is { } lockRenewalInterval)
        {
            AsyncResponseChannelOptions.EnsureTimerBacked(lockRenewalInterval, optionPath, nameof(AzureServiceBusSubscriberOptions.LockRenewalInterval));

            // The first renewal fires one full interval after the receive, and no Service Bus lock
            // lasts longer than LockDuration's 5-minute maximum — so an interval at or above it can
            // never beat lock expiry on ANY entity, and every slow job would redeliver.
            if (lockRenewalInterval >= MaxLockDuration)
            {
                throw new InvalidOperationException(
                    $"{optionPath}.{nameof(AzureServiceBusSubscriberOptions.LockRenewalInterval)} ({lockRenewalInterval}) must be shorter than " +
                    $"{MaxLockDuration.TotalMinutes:0} minutes, the maximum Service Bus LockDuration: a renewal that fires later can never beat lock expiry.");
            }
        }

        switch (subscriberOptions.AckMode)
        {
            case AzureServiceBusAckMode.AckAfterHandlerCompletes:
                // ShutdownTimeout is spent at shutdown even without a background drain: the receive that
                // is under way, settling what is in hand, joining the lock renewals and handing back what
                // never started share one; abandoning the messages that wait for their retry and then the
                // receiver close share another. They run SEQUENTIALLY on the stop path, so with
                // renewal on the budget must fit two; with renewal off all of them share one. A stop
                // that overruns the host's budget is ended in the middle: messages that were handled
                // and not completed yet are then delivered again.
                if (subscriberOptions.LockRenewalInterval is not null)
                {
                    ShutdownBudgetValidator.Validate(
                        "Azure Service Bus",
                        $"{nameof(AzureServiceBusAsyncResponseOptions)}.{nameof(AzureServiceBusAsyncResponseOptions.HostShutdownTimeout)}",
                        transportOptions.HostShutdownTimeout,
                        ($"{nameof(AzureServiceBusAsyncResponseOptions)}.{nameof(AzureServiceBusAsyncResponseOptions.ShutdownTimeout)} (last settlement and lock-renewal join)", transportOptions.ShutdownTimeout),
                        ($"{nameof(AzureServiceBusAsyncResponseOptions)}.{nameof(AzureServiceBusAsyncResponseOptions.ShutdownTimeout)} (receiver close)", transportOptions.ShutdownTimeout));
                }
                else
                {
                    ShutdownBudgetValidator.Validate(
                        "Azure Service Bus",
                        $"{nameof(AzureServiceBusAsyncResponseOptions)}.{nameof(AzureServiceBusAsyncResponseOptions.HostShutdownTimeout)}",
                        transportOptions.HostShutdownTimeout,
                        ($"{nameof(AzureServiceBusAsyncResponseOptions)}.{nameof(AzureServiceBusAsyncResponseOptions.ShutdownTimeout)} (receiver close)", transportOptions.ShutdownTimeout));
                }

                return;

            case AzureServiceBusAckMode.AckAfterEnqueue:
                if (subscriberOptions.BackgroundWorkerCount <= 0)
                {
                    throw new InvalidOperationException(
                        $"{optionPath}.{nameof(AzureServiceBusSubscriberOptions.BackgroundWorkerCount)} must be explicitly configured " +
                        $"when {nameof(AzureServiceBusSubscriberOptions.AckMode)} is {nameof(AzureServiceBusAckMode.AckAfterEnqueue)}.");
                }

                if (subscriberOptions.BackgroundQueueCapacity <= 0)
                {
                    throw new InvalidOperationException(
                        $"{optionPath}.{nameof(AzureServiceBusSubscriberOptions.BackgroundQueueCapacity)} must be explicitly configured " +
                        $"when {nameof(AzureServiceBusSubscriberOptions.AckMode)} is {nameof(AzureServiceBusAckMode.AckAfterEnqueue)}.");
                }

                AsyncResponseChannelOptions.EnsureTimerBacked(subscriberOptions.BackgroundDrainTimeout, optionPath, nameof(AzureServiceBusSubscriberOptions.BackgroundDrainTimeout));

                // Service Bus spends the background drain plus one ShutdownTimeout at shutdown —
                // shared by the receive that is under way, a Complete still in flight, the hand-back of a
                // batch's unstarted messages and the receiver close after it (there is no renewal task in
                // early ACK); both must fit the host budget.
                // The worker and response subscribers are two hosted services that the host stops
                // ONE AFTER THE OTHER inside one budget, so with both roles in early ACK both stop
                // paths are summed (Kafka/RabbitMQ parity). Each validated alone, the second
                // subscriber's drain could be cut off with already-completed messages still queued,
                // which Service Bus cannot redeliver. An ack-after-handler sibling is not added:
                // with it, one early-ACK role at the documented defaults would already fail
                // startup.
                var shutdownPath = $"{nameof(AzureServiceBusAsyncResponseOptions)}.{nameof(AzureServiceBusAsyncResponseOptions.ShutdownTimeout)}";
                var (other, otherPath) = role is AzureServiceBusSubscriberRole.Worker
                    ? (transportOptions.ResponseSubscriber, $"{nameof(AzureServiceBusAsyncResponseOptions)}.{nameof(AzureServiceBusAsyncResponseOptions.ResponseSubscriber)}")
                    : (transportOptions.WorkerSubscriber, $"{nameof(AzureServiceBusAsyncResponseOptions)}.{nameof(AzureServiceBusAsyncResponseOptions.WorkerSubscriber)}");
                List<(string, TimeSpan)> components =
                [
                    ($"{optionPath}.{nameof(AzureServiceBusSubscriberOptions.BackgroundDrainTimeout)}", subscriberOptions.BackgroundDrainTimeout),
                    (shutdownPath, transportOptions.ShutdownTimeout),
                ];
                if (other is { AckMode: AzureServiceBusAckMode.AckAfterEnqueue } && !ReferenceEquals(other, subscriberOptions))
                {
                    // Checked first, so the sum below only ever adds timer-backed values.
                    AsyncResponseChannelOptions.EnsureTimerBacked(other.BackgroundDrainTimeout, otherPath, nameof(AzureServiceBusSubscriberOptions.BackgroundDrainTimeout));
                    components.Add(($"{otherPath}.{nameof(AzureServiceBusSubscriberOptions.BackgroundDrainTimeout)}", other.BackgroundDrainTimeout));
                    components.Add(($"{shutdownPath} (other subscriber's hand-back and receiver close)", transportOptions.ShutdownTimeout));
                }

                ShutdownBudgetValidator.Validate(
                    "Azure Service Bus",
                    $"{nameof(AzureServiceBusAsyncResponseOptions)}.{nameof(AzureServiceBusAsyncResponseOptions.HostShutdownTimeout)}",
                    transportOptions.HostShutdownTimeout,
                    [.. components]);

                return;

            default:
                throw new InvalidOperationException(
                    $"{optionPath}.{nameof(AzureServiceBusSubscriberOptions.AckMode)} has unsupported value '{subscriberOptions.AckMode}'.");
        }
    }

    public static string Required(string? value, string name)
        => !string.IsNullOrWhiteSpace(value)
            ? value
            : throw new InvalidOperationException($"{nameof(AzureServiceBusAsyncResponseOptions)}.{name} must be configured.");
}
