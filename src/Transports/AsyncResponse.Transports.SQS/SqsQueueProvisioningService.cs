using Amazon.SQS;
using Amazon.SQS.Model;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using System.Text.Json;

namespace AsyncResponse.Transports.SQS;

/// <summary>
/// Provisions the worker and response queues (each with a dead-letter queue wired through a native
/// redrive policy) when <see cref="SqsAsyncResponseOptions.CreateQueues"/> is enabled. Registered
/// before the subscribers so provisioning completes before consumption starts; queues configured as
/// URLs are assumed to exist and are skipped.
/// </summary>
internal sealed class SqsQueueProvisioningService(
    IOptions<SqsAsyncResponseOptions> options,
    ISqsClient client,
    ILogger<SqsQueueProvisioningService> logger) : IHostedService
{
    private const int MaxAttempts = 40;

    /// <summary>The longest that SQS keeps a message, 14 days, in the seconds it counts in.</summary>
    private const string LongestRetention = "1209600";

    /// <summary>
    /// What a queue is only created with. <c>FifoQueue</c> cannot be changed afterwards: SetQueueAttributes rejects it with
    /// InvalidAttributeName, and that would abort the host's startup. For how long an existing dead-letter queue keeps its
    /// messages is the business of whoever set it up.
    /// </summary>
    private static readonly string[] CreateOnly = [QueueAttributeName.FifoQueue, QueueAttributeName.MessageRetentionPeriod];

    /// <summary>Creates the configured queues and their dead-letter pairs.</summary>
    public async Task StartAsync(CancellationToken cancellationToken)
    {
        var o = options.Value;
        if (!o.CreateQueues)
            return;

        SqsOptionsValidator.ValidateCommon(o);

        foreach (var queue in new[] { o.WorkerQueue, o.ResponseQueue })
        {
            if (SqsQueueAddress.IsUrl(queue))
            {
                logger.LogInformation("SQS queue {Queue} is configured as a URL; skipping provisioning.", queue);
                continue;
            }

            await EnsureQueueWithDeadLetterAsync(o, queue, cancellationToken).ConfigureAwait(false);
        }
    }

    /// <summary>No-op.</summary>
    public Task StopAsync(CancellationToken cancellationToken) => Task.CompletedTask;

    internal async Task EnsureQueueWithDeadLetterAsync(
        SqsAsyncResponseOptions o,
        string queueName,
        CancellationToken cancellationToken)
    {
        var fifo = SqsQueueAddress.IsFifo(queueName);
        // A FIFO queue's dead-letter queue must itself be FIFO, and FIFO names must end in ".fifo".
        var deadLetterQueueName = SqsQueueAddress.DeriveDeadLetterQueueName(queueName, o.DeadLetterQueueSuffix);

        var fifoAttributes = fifo
            ? new Dictionary<string, string>(StringComparer.Ordinal) { [QueueAttributeName.FifoQueue] = "true" }
            : new Dictionary<string, string>(StringComparer.Ordinal);

        // On a standard queue a message keeps the age it had when it is moved to the dead letters. At the default of four
        // days it can be gone soon after, and it may be all that tells of a stuck durable flow.
        var deadLetterAttributes = new Dictionary<string, string>(fifoAttributes, StringComparer.Ordinal)
        {
            [QueueAttributeName.MessageRetentionPeriod] = LongestRetention
        };
        var deadLetterQueueUrl = await CreateOrUpdateQueueAsync(deadLetterQueueName, deadLetterAttributes, cancellationToken)
            .ConfigureAwait(false);
        var deadLetterQueueArn = await RetryAsync(
            () => client.GetQueueArnAsync(deadLetterQueueUrl, cancellationToken),
            cancellationToken).ConfigureAwait(false);

        var attributes = new Dictionary<string, string>(fifoAttributes, StringComparer.Ordinal)
        {
            [QueueAttributeName.RedrivePolicy] = AsyncResponseJson.Serialize(new Dictionary<string, string>
            {
                ["deadLetterTargetArn"] = deadLetterQueueArn,
                ["maxReceiveCount"] = o.MaxReceiveCount.ToString()
            })
        };

        await CreateOrUpdateQueueAsync(queueName, attributes, cancellationToken).ConfigureAwait(false);

        logger.LogInformation(
            "SQS queue {Queue} provisioned with dead-letter queue {DeadLetterQueue} (maxReceiveCount={MaxReceiveCount}).",
            queueName,
            deadLetterQueueName,
            o.MaxReceiveCount);
    }

    private async Task<string> CreateOrUpdateQueueAsync(
        string queueName,
        IReadOnlyDictionary<string, string> attributes,
        CancellationToken cancellationToken)
    {
        return await RetryAsync(CreateAsync, cancellationToken).ConfigureAwait(false);

        async Task<string> CreateAsync()
        {
            try
            {
                return await client.CreateQueueAsync(queueName, attributes, cancellationToken).ConfigureAwait(false);
            }
            catch (QueueNameExistsException)
            {
                // The queue exists with different attributes (for example a redrive policy set by an
                // earlier run against a different DLQ ARN): converge by re-applying those that may
                // change. It is already FIFO, if it has to be, by the fact of its name.
                var queueUrl = await client.GetQueueUrlAsync(queueName, cancellationToken).ConfigureAwait(false);
                var updatable = new Dictionary<string, string>(StringComparer.Ordinal);
                foreach (var attribute in attributes)
                {
                    if (!CreateOnly.Contains(attribute.Key, StringComparer.Ordinal))
                        updatable[attribute.Key] = attribute.Value;
                }

                if (updatable.Count > 0)
                    await client.SetQueueAttributesAsync(queueUrl, updatable, cancellationToken).ConfigureAwait(false);
                return queueUrl;
            }
        }
    }

    private async Task<T> RetryAsync<T>(Func<Task<T>> operation, CancellationToken cancellationToken)
    {
        var o = options.Value;
        for (var attempt = 1; ; attempt++)
        {
            try
            {
                return await operation().ConfigureAwait(false);
            }
            catch (Exception ex) when (attempt < MaxAttempts && !cancellationToken.IsCancellationRequested && IsTransientProvisioningFailure(ex))
            {
                // Startup ordering against a fresh endpoint (LocalStack still booting, transient
                // networking) resolves within a few retries; anything persistent still surfaces.
                var delay = AsyncResponseRetry.Backoff(attempt, o.SubscriberRetryBaseDelay, o.SubscriberRetryMaxDelay);
                logger.LogWarning(ex, "SQS queue provisioning attempt {Attempt} failed; retrying in {Delay}.", attempt, delay);
                await Task.Delay(delay, cancellationToken).ConfigureAwait(false);
            }
        }
    }

    /// <summary>
    /// Only what can still succeed is worth another attempt: throttling and 5xx
    /// (<see cref="SqsWorkerTransport.IsTransient"/>), an endpoint that is not accepting connections yet
    /// (LocalStack still booting), SQS's eventual consistency right after a create or a recent delete, a
    /// client-side SDK failure that is no service answer at all (credentials or the instance-metadata
    /// endpoint not ready yet at pod start), and the SDK's own client-side timeouts, for an answer or
    /// for a connection: a <see cref="TimeoutException"/>, or an
    /// <see cref="OperationCanceledException"/> with the caller's token untouched (the caller's filter
    /// excludes our own cancellation). A deterministic rejection (AccessDenied, InvalidAttributeValue,
    /// an invalid queue name) fails the host's startup at once: all 40 attempts would only put that off
    /// by minutes of backoff.
    /// </summary>
    internal static bool IsTransientProvisioningFailure(Exception exception)
    {
        for (var current = exception; current is not null; current = current.InnerException)
        {
            if (SqsWorkerTransport.IsTransient(current)
                || current is QueueDoesNotExistException or QueueDeletedRecentlyException
                || current is HttpRequestException or System.Net.Sockets.SocketException or IOException
                || current is OperationCanceledException or TimeoutException
                || current is Amazon.Runtime.AmazonClientException)
            {
                return true;
            }
        }

        return false;
    }
}
