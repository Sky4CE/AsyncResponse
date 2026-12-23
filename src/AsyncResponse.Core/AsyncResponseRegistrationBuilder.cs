using AsyncResponse;
using Microsoft.Extensions.DependencyInjection.Extensions;

namespace Microsoft.Extensions.DependencyInjection;

/// <summary>
/// Fluent registration builder returned by <c>AddAsyncResponse()</c>. Chain a <em>channel</em>
/// (the response/recovery substrate), a worker <em>transport</em> (background-job dispatch), and a
/// durable-flow <em>state store</em> (the ledgers of flow runs):
/// <code>
/// services.AddAsyncResponse()
///         .WithInMemoryChannel()        // or .WithRedisChannel(...)
///         .WithInMemoryTransport()      // or .WithGooglePubSubTransport(...)
///         .WithInMemoryDurableFlows();  // or .WithPostgreSqlDurableFlows(...)
/// </code>
/// Exactly one of each is required — <c>AddAsyncResponse()</c> alone registers none of them, and an
/// app that starts without any one of them fails fast at host startup. Where responses, jobs, and
/// flow state live must be an explicit host-level choice.
/// </summary>
public sealed class AsyncResponseRegistrationBuilder
{
    internal AsyncResponseRegistrationBuilder(IServiceCollection services)
    {
        Services = services;

        // The callback dispatcher judges generic service names by what is registered, and this is where
        // the collection is at hand.
        services.TryAddSingleton(provider => new GenericServiceRegistrations(services, provider));
    }

    /// <summary>
    /// The underlying service collection, exposed for backend packages' <c>With…</c> extensions
    /// and for advanced manual registrations.
    /// </summary>
    public IServiceCollection Services { get; }
}
