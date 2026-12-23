using System.Diagnostics;
using System.Net;
using System.Net.Sockets;
using System.Text;
using Xunit;

namespace AsyncResponse.IntegrationTests;

/// <summary>
/// The Native AOT gate, runnable from any full local test run (no Docker, no fixture): publishes
/// the sample with <c>-warnaserror</c> — the exact bar CI's <c>integration-tests-aot</c> job
/// applies — and then boots the produced native binary and drives its core endpoints.
/// <para>
/// This exists because two whole classes of defect are invisible to a normal build + unit run:
/// ILC-only trim errors (e.g. anonymous-type LINQ projections lower to the
/// RequiresUnreferencedCode <c>Expression.New</c> overload that the Roslyn analyzer never flags),
/// and runtime-only Native AOT breaks (missing JSON metadata for a statically-referenced type,
/// <c>Type.GetInterfaceMap</c> over default-interface-method interfaces, anonymous endpoint
/// returns under the Request Delegate Generator). Every one of those has bitten this repo; this
/// test makes them fail a local "run all tests" instead of the pipeline.
/// </para>
/// <para>Set <c>ASYNCRESPONSE_SKIP_AOT_GATE=1</c> to skip locally when iterating quickly.</para>
/// </summary>
[Trait(Batches.Trait, Batches.None)]
public sealed class NativeAotPublishGateTests
{
    private static readonly TimeSpan PublishTimeout = TimeSpan.FromMinutes(12);

    [Fact]
    public async Task Sample_PublishesNativeAot_AndServesCoreScenarios()
    {
        Assert.SkipWhen(
            Environment.GetEnvironmentVariable("ASYNCRESPONSE_SKIP_AOT_GATE") == "1",
            "ASYNCRESPONSE_SKIP_AOT_GATE=1 — Native AOT gate skipped by request.");

        var repoRoot = FindRepoRoot();
        var output = Path.Combine(Path.GetTempPath(), $"ar-aot-gate-{Guid.NewGuid():N}");
        try
        {
            // 1) The compile-time gate: Roslyn analyzers AND ILC trim analysis, warnings as
            //    errors — identical severity to CI, so ILC-only findings fail here first.
            var publish = await RunAsync(
                "dotnet",
                [
                    "publish",
                    Path.Combine("samples", "AsyncResponse.Sample", "AsyncResponse.Sample.csproj"),
                    "-c", "Release",
                    "-warnaserror",
                    // The gate is about trim and AOT findings. With every warning an error, an
                    // advisory feed that does not answer (NU1900) would fail it as well; the
                    // ordinary restore does the audit.
                    "-p:NuGetAudit=false",
                    "-o", output,
                    // No persistent build children: the Roslyn compiler server and MSBuild
                    // node-reuse workers would inherit this test host's redirected pipes and
                    // keep the runner process "still running" after the tests finish (the
                    // Rider/VSTest lingering-process warning).
                    "-nodeReuse:false",
                    "-p:UseSharedCompilation=false",
                ],
                repoRoot,
                PublishTimeout);

            if (MissingNativeToolchainProbe(publish.ExitCode, publish.Output) is { } missingToolchain)
            {
                Assert.Skip(
                    $"Native AOT publish needs the platform native toolchain (matched probe: \"{missingToolchain}\"; " +
                    "Windows: 'Desktop development with C++'; Linux: clang + zlib1g-dev). Install it to run the " +
                    "AOT gate locally. Publish output tail: " +
                    Tail(publish.Output, 500));
            }

            Assert.True(
                publish.ExitCode == 0,
                $"Native AOT publish failed (exit {publish.ExitCode}) — an ILC trim error or analyzer regression. " +
                $"Output tail:\n{Tail(publish.Output, 4000)}");

            // 2) The runtime gate: boot the native binary (in-memory channel/transport, no
            //    external dependencies) and drive a request/response round-trip plus a durable
            //    flow to completion.
            var binary = Path.Combine(output, OperatingSystem.IsWindows() ? "AsyncResponse.Sample.exe" : "AsyncResponse.Sample");
            Assert.True(File.Exists(binary), $"Published binary not found at {binary}.");

            var port = GetFreePort();
            using var app = new Process();
            app.StartInfo = new ProcessStartInfo(binary)
            {
                WorkingDirectory = output,
                UseShellExecute = false,
                RedirectStandardOutput = true,
                RedirectStandardError = true,
                Environment =
                {
                    ["ASPNETCORE_HTTP_PORTS"] = port.ToString(),
                    ["AsyncResponse__Channel"] = "InMemory",
                    ["AsyncResponse__Transport"] = "InMemory",
                    // A published binary runs as Production, where the sample's simulation and
                    // ledger routes (GET /durable-flow/{id} below) are gated off; opt in like
                    // the integration AppHost does.
                    ["Sample__EnableTestEndpoints"] = "true",
                },
            };
            var appLog = new StringBuilder();
            app.OutputDataReceived += (_, e) => { if (e.Data is not null) lock (appLog) appLog.AppendLine(e.Data); };
            app.ErrorDataReceived += (_, e) => { if (e.Data is not null) lock (appLog) appLog.AppendLine(e.Data); };
            app.Start();
            app.BeginOutputReadLine();
            app.BeginErrorReadLine();

            try
            {
                using var client = new HttpClient { BaseAddress = new Uri($"http://localhost:{port}") };

                await WaitForAliveAsync(client, app, appLog);

                var roundTrip = await client.PostAsync("/request-response?behavior=Succeed", content: null);
                Assert.True(
                    roundTrip.StatusCode == HttpStatusCode.OK,
                    $"/request-response returned {(int)roundTrip.StatusCode} on the native binary. App log tail:\n{Tail(appLog.ToString(), 3000)}");
                Assert.Contains("\"message\":\"done\"", await roundTrip.Content.ReadAsStringAsync(), StringComparison.Ordinal);

                var start = await client.PostAsync("/durable-flow?name=aot-gate", content: null);
                Assert.Equal(HttpStatusCode.OK, start.StatusCode);
                var flowId = System.Text.Json.JsonDocument.Parse(await start.Content.ReadAsStringAsync())
                    .RootElement.GetProperty("flowId").GetString();

                var deadline = DateTime.UtcNow + TimeSpan.FromSeconds(60);
                var status = -1;
                while (DateTime.UtcNow < deadline)
                {
                    var state = await client.GetAsync($"/durable-flow/{flowId}");
                    if (state.StatusCode == HttpStatusCode.OK)
                    {
                        status = System.Text.Json.JsonDocument.Parse(await state.Content.ReadAsStringAsync())
                            .RootElement.GetProperty("status").GetInt32();
                        if (status == 1) // FlowRunStatus.Succeeded
                            break;
                    }

                    await Task.Delay(250);
                }

                Assert.True(status == 1, $"Durable flow did not reach Succeeded on the native binary (last status {status}). App log tail:\n{Tail(appLog.ToString(), 3000)}");
            }
            finally
            {
                try
                {
                    app.Kill(entireProcessTree: true);
                }
                catch (InvalidOperationException)
                {
                    // Already exited.
                }

                // Reap + stop the async readers so no pending pipe reads outlive the test.
                app.WaitForExit(5_000);
                app.CancelOutputRead();
                app.CancelErrorRead();
            }
        }
        finally
        {
            try
            {
                Directory.Delete(output, recursive: true);
            }
            catch (IOException)
            {
                // Best-effort cleanup of the publish output.
            }
        }
    }

    private static async Task WaitForAliveAsync(HttpClient client, Process app, StringBuilder appLog)
    {
        var deadline = DateTime.UtcNow + TimeSpan.FromSeconds(30);
        while (DateTime.UtcNow < deadline)
        {
            if (app.HasExited)
                Assert.Fail($"Native binary exited early (code {app.ExitCode}). App log tail:\n{Tail(appLog.ToString(), 3000)}");

            try
            {
                if ((await client.GetAsync("/alive")).IsSuccessStatusCode)
                    return;
            }
            catch (HttpRequestException)
            {
                // Not listening yet.
            }

            await Task.Delay(200);
        }

        Assert.Fail($"Native binary never answered /alive. App log tail:\n{Tail(appLog.ToString(), 3000)}");
    }

    private static async Task<(int ExitCode, string Output)> RunAsync(string command, string[] args, string workingDirectory, TimeSpan timeout)
    {
        using var process = new Process();
        process.StartInfo = new ProcessStartInfo(command)
        {
            WorkingDirectory = workingDirectory,
            UseShellExecute = false,
            RedirectStandardOutput = true,
            RedirectStandardError = true,
        };
        process.StartInfo.Environment["MSBUILDDISABLENODEREUSE"] = "1";
        process.StartInfo.Environment["DOTNET_CLI_USE_MSBUILD_SERVER"] = "0";
        foreach (var arg in args)
            process.StartInfo.ArgumentList.Add(arg);

        var output = new StringBuilder();
        process.OutputDataReceived += (_, e) => { if (e.Data is not null) lock (output) output.AppendLine(e.Data); };
        process.ErrorDataReceived += (_, e) => { if (e.Data is not null) lock (output) output.AppendLine(e.Data); };
        process.Start();
        process.BeginOutputReadLine();
        process.BeginErrorReadLine();

        using var cts = new CancellationTokenSource(timeout);
        try
        {
            await process.WaitForExitAsync(cts.Token);

            // Parameterless WaitForExit also drains the redirected streams to EOF; with build
            // daemons disabled above nothing holds the pipe handles, so this returns promptly.
            process.WaitForExit();
        }
        catch (OperationCanceledException)
        {
            try
            {
                process.Kill(entireProcessTree: true);
                process.WaitForExit(5_000);
            }
            catch (InvalidOperationException)
            {
            }

            Assert.Fail($"'{command} {string.Join(' ', args)}' timed out after {timeout}. Output tail:\n{Tail(output.ToString(), 3000)}");
        }

        return (process.ExitCode, output.ToString());
    }

    private static readonly string[] MissingNativeToolchainProbes =
    [
        "Platform linker not found",
        "Platform linker ('",
        "Microsoft.DotNet.ILCompiler is not supported",
    ];

    /// <summary>
    /// Returns the matched missing-toolchain probe when — and only when — skipping is legitimate:
    /// the publish failed, its output matches a known toolchain-absence diagnostic, and it carries
    /// no trim/AOT analysis finding. A failure WITH an ILC finding must fail the gate even if
    /// toolchain-probe text also appears in the output: with <c>-warnaserror</c> those findings are
    /// the exact defect class this gate exists to catch, and a skip would green-light them.
    /// </summary>
    internal static string? MissingNativeToolchainProbe(int exitCode, string output)
    {
        if (exitCode == 0 || ContainsTrimOrAotAnalysisFinding(output))
            return null;

        foreach (var probe in MissingNativeToolchainProbes)
        {
            if (output.Contains(probe, StringComparison.OrdinalIgnoreCase))
                return probe;
        }

        return null;
    }

    // "warning ILxxxx" counts too: -warnaserror fails the publish on the warning even when a
    // component prints it un-promoted, so its presence in a failing publish is a real finding.
    internal static bool ContainsTrimOrAotAnalysisFinding(string output)
        => output.Contains("error IL2", StringComparison.OrdinalIgnoreCase)
           || output.Contains("error IL3", StringComparison.OrdinalIgnoreCase)
           || output.Contains("warning IL2", StringComparison.OrdinalIgnoreCase)
           || output.Contains("warning IL3", StringComparison.OrdinalIgnoreCase);

    private static string FindRepoRoot()
    {
        var directory = new DirectoryInfo(AppContext.BaseDirectory);
        while (directory is not null)
        {
            if (File.Exists(Path.Combine(directory.FullName, "AsyncResponse.slnx")))
                return directory.FullName;
            directory = directory.Parent!;
        }

        throw new InvalidOperationException("Repository root (AsyncResponse.slnx) not found above the test base directory.");
    }

    private static int GetFreePort()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        return ((IPEndPoint)listener.LocalEndpoint).Port;
    }

    private static string Tail(string text, int maxChars)
        => text.Length <= maxChars ? text : text[^maxChars..];
}
