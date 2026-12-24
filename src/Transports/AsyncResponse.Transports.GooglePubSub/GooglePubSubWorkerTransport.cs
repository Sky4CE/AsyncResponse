using Google.Api.Gax;
using Google.Api.Gax.Grpc;
using Google.Cloud.PubSub.V1;
using Google.Protobuf;
using Microsoft.Extensions.Options;
using System.Diagnostics;
using System.Text.Json;

namespace AsyncResponse.Transports.GooglePubSub;

/// <summary>
/// Publishes <see cref="WorkerJobEnvelope"/> messages to a Google Pub/Sub topic.
/// </summary>
/// <remarks>
/// The publisher client is created lazily and re-created on demand: a transient build failure when the
/// first job is published does not permanently break the transport (a faulted build attempt is not cached).
/// A publish waits for Pub/Sub no longer than <see cref="GooglePubSubAsyncResponseOptions.PublishTimeout"/>.
/// </remarks>
public sealed class GooglePubSubWorkerTransport : IWorkerTransportInFlightLimit, IAsyncDisposable
{
    /// <summary>How long the client library gives one call by default.</summary>
    private static readonly TimeSpan LibraryCallLimit = TimeSpan.FromSeconds(60);

    /// <summary>The Pub/Sub attribute-value size limit, in UTF-8 bytes.</summary>
    private const int MaxAttributeValueBytes = 1024;

    private readonly GooglePubSubAsyncResponseOptions _options;
    private readonly Func<CancellationToken, Task<IGooglePubSubPublisherClient>> _publisherFactory;
    private readonly SemaphoreSlim _publisherGate = new(1, 1);
    private IGooglePubSubPublisherClient? _publisher;
    private readonly SemaphoreSlim _places = Places(Math.Max(250, 100 * Environment.ProcessorCount));
    private int _disposeGate;
    private bool _disposed;

    /// <summary>Clocks the limit of a publish; replaced by tests to drive it virtually.</summary>
    internal TimeProvider Clock { get; init; } = TimeProvider.System;

    /// <summary>
    /// How many jobs are left with the client library at once, those whose callers have given up included. It
    /// sends one batch per processor at a time and queues the rest without a limit. In an outage that queue
    /// would hold every publish made meanwhile, and all of them would be sent after it, also those that have
    /// been enqueued again since. The default is what the library can have on the wire: a batch of 100 per
    /// processor. A publish beyond it waits for its place, within its own limit.
    /// </summary>
    internal int MaxPublishesInFlight
    {
        init => _places = Places(value);
    }

    private static SemaphoreSlim Places(int count) => new(count, count);

    /// <summary>Runs the GooglePubSubWorkerTransport operation.</summary>
    public GooglePubSubWorkerTransport(IOptions<GooglePubSubAsyncResponseOptions> options)
        : this(options, cancellationToken => CreatePublisherAsync(options.Value, cancellationToken))
    {
    }

    internal GooglePubSubWorkerTransport(
        IOptions<GooglePubSubAsyncResponseOptions> options,
        Func<CancellationToken, Task<IGooglePubSubPublisherClient>> publisherFactory)
    {
        _options = options.Value;
        _ = GooglePubSubOptionsValidator.Required(_options.ProjectId, nameof(_options.ProjectId));
        _ = GooglePubSubOptionsValidator.Required(_options.WorkerTopicId, nameof(_options.WorkerTopicId));
        GooglePubSubOptionsValidator.ValidateTimeouts(_options);
        // Advertised below as the in-flight ceiling, whose contract is "positive": check it here
        // as well as in the subscriber, which may start later than the first consumer of the value.
        GooglePubSubOptionsValidator.ValidateMaxTotalAckExtension(
            _options.WorkerSubscriber,
            $"{nameof(GooglePubSubAsyncResponseOptions)}.{nameof(GooglePubSubAsyncResponseOptions.WorkerSubscriber)}");
        _publisherFactory = publisherFactory;
    }

    /// <summary>
    /// The worker subscriber's <see cref="GooglePubSubSubscriberOptions.MaxTotalAckExtension"/>: past
    /// it the Pub/Sub client stops extending the job's ack deadline and Pub/Sub redelivers the same
    /// job while its first handler is still running. <c>null</c> when the worker subscriber uses
    /// <see cref="GooglePubSubAckMode.AckAfterEnqueue"/> — the delivery is settled at enqueue, so no
    /// handler is ever held against the ceiling.
    /// <para>
    /// The subscriber and this publisher read the same options instance, so the value is the one the
    /// consuming side applies. Pub/Sub redelivers up to one ack deadline (60 seconds) <em>after</em>
    /// the extension lapses; advertising the extension itself keeps the engine on the safe side.
    /// </para>
    /// </summary>
    public TimeSpan? MaxInFlightDuration
        => _options.WorkerSubscriber.AckMode is GooglePubSubAckMode.AckAfterEnqueue
            ? null
            : _options.WorkerSubscriber.MaxTotalAckExtension;

    private async Task<IGooglePubSubPublisherClient> GetPublisherAsync(CancellationToken cancellationToken)
    {
        // The lock-free fast path checks disposal too: dispose leaves the cached publisher in
        // place, so a later publish would reach the shut-down PublisherClient instead of the
        // transport-named ObjectDisposedException the gated path throws.
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed), this);
        var publisher = Volatile.Read(ref _publisher);
        if (publisher is not null)
            return publisher;

        await _publisherGate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            ObjectDisposedException.ThrowIf(_disposed, this);
            if (_publisher is not null)
                return _publisher;

            // Assign only after the await succeeds, so a faulted build attempt is not cached and the next
            // publish retries instead of awaiting a permanently faulted task. The token reaches the build
            // itself (a credential or metadata lookup can stall), and ends the wait for one that ignores it:
            // everybody else waits at this gate.
            var building = _publisherFactory(cancellationToken);
            IGooglePubSubPublisherClient created;
            try
            {
                created = await building.WaitAsync(cancellationToken).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (!building.IsCompleted)
            {
                _ = ShutDownUnusedAsync(building);
                throw;
            }

            _publisher = created;
            return created;
        }
        finally
        {
            _publisherGate.Release();
        }
    }

    /// <summary>A client that was finished after nobody waited for it any more is not left open.</summary>
    private async Task ShutDownUnusedAsync(Task<IGooglePubSubPublisherClient> building)
    {
        try
        {
            var unused = await building.ConfigureAwait(false);
            await unused.ShutdownAsync(_options.ShutdownTimeout).ConfigureAwait(false);
        }
        catch
        {
            // Whoever waited for it has been told that it was not ready in time.
        }
    }

    [System.Diagnostics.CodeAnalysis.ExcludeFromCodeCoverage]
    private static async Task<IGooglePubSubPublisherClient> CreatePublisherAsync(
        GooglePubSubAsyncResponseOptions options,
        CancellationToken cancellationToken)
    {
        var publisher = await CreatePublisherBuilder(options).BuildAsync(cancellationToken).ConfigureAwait(false);
        return new GooglePubSubPublisherClientAdapter(publisher);
    }

    internal static PublisherClientBuilder CreatePublisherBuilder(GooglePubSubAsyncResponseOptions options)
    {
        var projectId = GooglePubSubOptionsValidator.Required(options.ProjectId, nameof(options.ProjectId));
        var topicId = GooglePubSubOptionsValidator.Required(options.WorkerTopicId, nameof(options.WorkerTopicId));

        // A call the service does not answer holds one of the client library's few connections. Past the
        // limit of a publish nobody waits for it any more, so it ends then, a second later: the caller
        // hears of its own limit, not of the call's.
        var settings = new PublisherServiceApiSettings();
        var callLimit = options.PublishTimeout + TimeSpan.FromSeconds(1);
        if (callLimit < LibraryCallLimit)
            settings.PublishSettings = settings.PublishSettings.WithExpiration(Expiration.FromTimeout(callLimit));

        // EmulatorOrProduction honors PUBSUB_EMULATOR_HOST when present (local dev / tests) and uses
        // real Google Cloud otherwise.
        return new PublisherClientBuilder
        {
            TopicName = TopicName.FromProjectTopic(projectId, topicId),
            EmulatorDetection = EmulatorDetection.EmulatorOrProduction,
            ApiSettings = settings
        };
    }

    /// <summary>Publishes the supplied message.</summary>
    public async Task PublishAsync(WorkerJobEnvelope job, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(job);

        var activity = AsyncResponseDiagnostics.StartActivity(
            "asyncresponse.worker.publish",
            ActivityKind.Producer,
            job.CorrelationId);
        using var spanStop = AsyncResponseDiagnostics.StopOnExit(activity);
        activity?.SetTag("asyncresponse.transport", "google_pubsub");
        activity?.SetTag("messaging.system", "gcp_pubsub");
        activity?.SetTag("messaging.destination.name", _options.WorkerTopicId);
        AsyncResponseDiagnostics.SetReplyTarget(activity, job.ReplyTarget);
        AsyncResponseDiagnostics.SetWorker(activity, job.Call);

        try
        {
            var message = new PubsubMessage
            {
                Data = ByteString.CopyFromUtf8(AsyncResponseJson.Serialize(job))
            };

            // Pub/Sub rejects an attribute value over 1024 bytes, and with it the whole publish,
            // while a portable correlation id may be 400 UTF-16 units: up to 1200 UTF-8 bytes of
            // CJK text. The worker path reads the id from the body, so an oversized id simply
            // travels without the (diagnostic) attribute.
            if (!string.IsNullOrWhiteSpace(job.CorrelationId)
                && System.Text.Encoding.UTF8.GetByteCount(job.CorrelationId) <= MaxAttributeValueBytes)
            {
                message.Attributes[_options.CorrelationIdAttribute] = job.CorrelationId;
            }

            var messageId = await PublishWithinLimitAsync(message, cancellationToken).ConfigureAwait(false);
            activity?.SetTag("messaging.message.id", messageId);
        }
        catch (Exception ex)
        {
            AsyncResponseDiagnostics.SetError(activity, ex);
            throw;
        }
    }

    /// <summary>
    /// Publishes one message and returns its id once Pub/Sub has confirmed it. Everything together, building
    /// the client and waiting for a place included, takes no longer than
    /// <see cref="GooglePubSubAsyncResponseOptions.PublishTimeout"/>; then it ends with a
    /// <see cref="TimeoutException"/> that says whether the message can still arrive.
    /// </summary>
    private async Task<string> PublishWithinLimitAsync(PubsubMessage message, CancellationToken cancellationToken)
    {
        using var lapse = new CancellationTokenSource(_options.PublishTimeout, Clock);
        using var limit = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, lapse.Token);
        IGooglePubSubPublisherClient? publisher = null;
        Task<string>? publishing = null;
        try
        {
            publisher = await GetPublisherAsync(limit.Token).ConfigureAwait(false);
            await _places.WaitAsync(limit.Token).ConfigureAwait(false);
            try
            {
                ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed), this);
                publishing = publisher.PublishAsync(message, limit.Token);
            }
            finally
            {
                // Not when this caller stops waiting: the message is with the client library until it is done.
                _ = GiveBackPlaceAsync(publishing);
            }

            return await publishing.WaitAsync(limit.Token).ConfigureAwait(false);
        }
        catch (OperationCanceledException ex) when (limit.IsCancellationRequested)
        {
            // It ended in the instant the wait gave up: how it ended is the truth.
            if (publishing is { IsCompleted: true })
                return await publishing.ConfigureAwait(false);

            cancellationToken.ThrowIfCancellationRequested();
            var topic = _options.WorkerTopicId;
            var limitText = $"{_options.PublishTimeout} ({nameof(GooglePubSubAsyncResponseOptions.PublishTimeout)})";
            throw new TimeoutException(
                publishing is not null
                    ? $"Google Pub/Sub did not confirm the job published to topic '{topic}' within {limitText}. It may have been accepted all the same."
                : publisher is not null
                    ? $"Google Pub/Sub does not answer: the job for topic '{topic}' waited behind other unanswered publishes for {limitText}. It was not sent."
                    : $"The Google Pub/Sub publisher client was not ready within {limitText}. The job for topic '{topic}' was not sent.",
                ex);
        }
    }

    private async Task GiveBackPlaceAsync(Task? publishing)
    {
        if (publishing is not null)
            await publishing.ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
        _places.Release();
    }

    /// <summary>Releases resources held by this instance.</summary>
    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposeGate, 1) != 0)
            return;

        await _publisherGate.WaitAsync().ConfigureAwait(false);
        try
        {
            _disposed = true;
            if (_publisher is not null)
            {
                // Best effort, like the RabbitMQ/Azure Service Bus worker transports' closes: the
                // SDK CANCELS the returned task when the timeout expires before the backlog
                // flushes, and this is a container-created singleton — a throw here escapes
                // ServiceProvider.DisposeAsync and aborts the disposal of every service after it.
                try
                {
                    await _publisher.ShutdownAsync(_options.ShutdownTimeout).ConfigureAwait(false);
                }
                catch
                {
                    // Best effort.
                }
            }
        }
        finally
        {
            // Release, never Dispose: SemaphoreSlim.Dispose does not complete pending WaitAsync
            // waiters, so disposing here would strand publishers parked on the gate forever (and
            // the first woken waiter's finally would throw trying to Release a disposed
            // semaphore, never handing the permit on). Released, each parked waiter wakes in
            // turn and observes _disposed; the gate holds no unmanaged resources, so leaving it
            // undisposed leaks nothing.
            _publisherGate.Release();
        }
    }
}
