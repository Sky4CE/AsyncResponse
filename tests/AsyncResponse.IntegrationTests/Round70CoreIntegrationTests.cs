using AsyncResponse.Sample;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Mvc.Testing;
using Microsoft.Extensions.DependencyInjection;
using System.Net;
using System.Text.Json;
using Xunit;

namespace AsyncResponse.IntegrationTests;

/// <summary>
/// What the sample's health route tells a caller nobody has authenticated. In-process on the in-memory
/// providers, no Docker.
/// </summary>
[Trait(Batches.Trait, Batches.None)]
public sealed class Round70CoreIntegrationTests
{
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task TheHealthRoute_NamesNoStuckFlow_UnlessTheTestEndpointsAreOn(bool testEndpoints)
    {
        await using var factory = new SampleFactory(testEndpoints);
        using var client = factory.CreateClient();
        var correlationId = $"stuck-{Guid.NewGuid():N}";
        await factory.Services.GetRequiredService<IRecoveryStateStore>().SaveAsync(
            correlationId,
            new RecoveryState
            {
                RegistrationId = Guid.NewGuid(),
                CorrelationId = correlationId,
                PayloadTypeFullName = typeof(OperationResult).FullName,
                RegisteredAtUtc = DateTime.UtcNow.AddHours(-1)
            },
            TimeSpan.FromMinutes(10));

        // The sample's watchdog scans every second.
        var report = await UntilDegradedAsync(client);

        using var document = JsonDocument.Parse(report);
        var names = document.RootElement.EnumerateObject().Select(property => property.Name);
        Assert.Equal(testEndpoints ? ["status", "checks"] : ["status"], names);
        Assert.Equal(testEndpoints, report.Contains(correlationId, StringComparison.Ordinal));
    }

    private static async Task<string> UntilDegradedAsync(HttpClient client)
    {
        var giveUp = DateTime.UtcNow.AddSeconds(30);
        while (true)
        {
            using var response = await client.GetAsync("/healthz");
            Assert.Equal(HttpStatusCode.OK, response.StatusCode);
            var report = await response.Content.ReadAsStringAsync();
            using var document = JsonDocument.Parse(report);
            if (document.RootElement.GetProperty("status").GetString() == "Degraded")
                return report;

            Assert.True(DateTime.UtcNow < giveUp, $"The health route never reported the stuck flow: {report}");
            await Task.Delay(100);
        }
    }

    /// <summary><see cref="SampleFlowService"/> only identifies the sample's assembly: the AppHost has a <c>Program</c> too.</summary>
    private sealed class SampleFactory(bool testEndpoints) : WebApplicationFactory<SampleFlowService>
    {
        protected override void ConfigureWebHost(IWebHostBuilder builder)
        {
            builder.UseEnvironment("Production");
            builder.UseSetting("AsyncResponse:Channel", "InMemory");
            builder.UseSetting("AsyncResponse:Transport", "InMemory");
            builder.UseSetting("Sample:EnableTestEndpoints", testEndpoints ? "true" : "false");
        }
    }
}
