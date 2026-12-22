using System.Diagnostics;
using ColdStartContracts;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Xunit;

namespace AsyncResponse.Tests;

/// <summary>Alone in the run: the test starts a second test host, which would starve timing-sensitive tests beside it.</summary>
[CollectionDefinition(nameof(Round68ColdStartTests), DisableParallelization = true)]
public sealed class Round68ColdStartCollection;

/// <summary>
/// Lost-subscriber recovery in a process that has only just started. .NET loads an assembly when
/// code using it first runs, so such a process has registered the callback service but not loaded
/// the payload type its method takes. The recorded type name then did not resolve, the successful
/// response could not be classified, and the failure callback ran.
/// <para>
/// This test process loads assemblies all the time, so the fact runs in a second process: it
/// starts this test assembly again with a filter for itself, and there runs the scenario.
/// </para>
/// </summary>
[Collection(nameof(Round68ColdStartTests))]
public sealed class Round68ColdStartTests
{
    /// <summary>Set for the second process only.</summary>
    private const string FreshProcessVariable = "ASYNCRESPONSE_TESTS_COLD_START";

    private const string CorrelationId = "round68-cold-start";

    // Spelled out, as the recovery store holds it: typeof would load the assembly.
    private const string PayloadAssembly = "ColdStartContracts";
    private const string PayloadTypeName = "ColdStartContracts.ColdStartResult";

    // Only a hang guard: a second test host starts and discovers here, on a loaded CI machine.
    private static readonly TimeSpan HangGuard = TimeSpan.FromMinutes(3);

    private interface IColdStartFlow
    {
        Task CompletedAsync(ColdStartResult result);

        Task FailedAsync(Exception exception);
    }

    private sealed class ColdStartFlow : IColdStartFlow
    {
        public string? CompletedOrder { get; private set; }

        public Exception? Failure { get; private set; }

        public Task CompletedAsync(ColdStartResult result)
        {
            CompletedOrder = result.OrderId;
            return Task.CompletedTask;
        }

        public Task FailedAsync(Exception exception)
        {
            Failure = exception;
            return Task.CompletedTask;
        }
    }

    [Fact]
    public async Task ALateSuccess_Resumes_InAProcessThatHasNotLoadedThePayloadType()
    {
        if (Environment.GetEnvironmentVariable(FreshProcessVariable) is not null)
        {
            await RecoverInThisProcessAsync();
            return;
        }

        var testAssembly = typeof(Round68ColdStartTests).Assembly.Location;
        var startInfo = new ProcessStartInfo
        {
            // The muxer that launched this run when it says so, PATH otherwise.
            FileName = Environment.GetEnvironmentVariable("DOTNET_HOST_PATH") is { Length: > 0 } host && File.Exists(host) ? host : "dotnet",
            WorkingDirectory = Path.GetDirectoryName(testAssembly)!,
            RedirectStandardOutput = true,
            RedirectStandardError = true,
            UseShellExecute = false,
            CreateNoWindow = true,
        };
        startInfo.ArgumentList.Add(testAssembly);
        startInfo.ArgumentList.Add("--filter-method");
        startInfo.ArgumentList.Add($"{typeof(Round68ColdStartTests).FullName}.{nameof(ALateSuccess_Resumes_InAProcessThatHasNotLoadedThePayloadType)}");
        startInfo.Environment[FreshProcessVariable] = "1";

        using var process = Process.Start(startInfo)!;

        // Read while it runs: a full pipe would block the process.
        var output = process.StandardOutput.ReadToEndAsync();
        var errors = process.StandardError.ReadToEndAsync();
        using var hangGuard = new CancellationTokenSource(HangGuard);
        try
        {
            await process.WaitForExitAsync(hangGuard.Token);
        }
        catch (OperationCanceledException)
        {
            process.Kill(entireProcessTree: true);
            Assert.Fail($"The fresh process was still running after {HangGuard} and was killed.{Environment.NewLine}{await output}{await errors}");
        }

        // Zero only when the filtered fact ran there and passed: a run without tests fails as well.
        Assert.True(process.ExitCode == 0, $"The scenario failed in the fresh process (exit code {process.ExitCode}).{Environment.NewLine}{await output}{await errors}");
    }

    private static async Task RecoverInThisProcessAsync()
    {
        Assert.False(PayloadAssemblyIsLoaded(), $"{PayloadAssembly} is loaded before the response arrives, so this run proves nothing.");

        var flow = new ColdStartFlow();
        var services = new ServiceCollection();
        services.AddSingleton(typeof(ILogger<>), typeof(NullLogger<>));
        services.AddSingleton<ILoggerFactory, NullLoggerFactory>();
        services.AddSingleton<IColdStartFlow>(flow);
        services.AddAsyncResponse().WithInMemoryChannel();
        await using var provider = services.BuildServiceProvider();

        // The registration a waiter of the previous process left in the store.
        await provider.GetRequiredService<IRecoveryStateStore>().SaveAsync(
            CorrelationId,
            new RecoveryState
            {
                RegistrationId = Guid.NewGuid(),
                CorrelationId = CorrelationId,
                PayloadTypeFullName = PayloadTypeName,
                RegisteredAtUtc = DateTime.UtcNow,
                ResumeCallback = Callback(nameof(IColdStartFlow.CompletedAsync), PlaceholderType.Payload),
                FailureCallback = Callback(nameof(IColdStartFlow.FailedAsync), PlaceholderType.Exception)
            },
            TimeSpan.FromHours(1));

        await provider.GetRequiredService<IAsyncResponseIngress>()
            .HandleResponseMessageAsync("""{"OrderId":"order-7"}""", CorrelationId);

        Assert.Null(flow.Failure);
        Assert.Equal("order-7", flow.CompletedOrder);
        Assert.True(PayloadAssemblyIsLoaded());
    }

    private static ReflectionCallDto Callback(string method, PlaceholderType argument) => new()
    {
        ServiceInterfaceFullName = typeof(IColdStartFlow).FullName!,
        MethodName = method,
        Params = [CallbackParam.ForPlaceholder(argument)]
    };

    private static bool PayloadAssemblyIsLoaded()
        => AppDomain.CurrentDomain.GetAssemblies().Any(assembly => assembly.GetName().Name == PayloadAssembly);
}
