using System.Diagnostics.Metrics;
using AsyncResponse.Sample;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Mvc.Testing;
using Xunit;

namespace AsyncResponse.IntegrationTests;

/// <summary>
/// The telemetry setup the samples share, which teams copy into their own hosts. In process, no Docker.
/// </summary>
[Trait(Batches.Trait, Batches.None)]
public sealed class Round69SampleTests
{
    /// <summary>
    /// The shared setup subscribed to the library's traces and not to its meter, so none of the
    /// asyncresponse.* metrics reached the dashboard, and nothing said so.
    /// </summary>
    [Fact]
    public async Task TheSamplesTelemetry_ListensToTheLibrarysMeter()
    {
        await using var factory = new SampleFactory();
        using var client = factory.CreateClient(); // starts the host, and with it the metrics pipeline

        // An instrument is enabled as soon as somebody listens to its meter, and listeners go by name.
        using var library = new Meter(AsyncResponseDiagnostics.MeterName);
        using var unknown = new Meter("AsyncResponse.IntegrationTests.NobodyListens");
        Assert.True(library.CreateCounter<long>("asyncresponse.itest.probe").Enabled);
        Assert.False(unknown.CreateCounter<long>("probe").Enabled);
    }

    private sealed class SampleFactory : WebApplicationFactory<SampleFlowService>
    {
        protected override void ConfigureWebHost(IWebHostBuilder builder)
        {
            builder.UseEnvironment("Development");
            builder.UseSetting("AsyncResponse:Channel", "InMemory");
            builder.UseSetting("AsyncResponse:Transport", "InMemory");

            // Metrics are collected only for an exporter, and the samples add one only with an address to
            // send to. Nothing listens on this port: an export fails quietly.
            builder.UseSetting("OTEL_EXPORTER_OTLP_ENDPOINT", "http://127.0.0.1:9");
        }
    }
}
