using System.Diagnostics;
using System.Net;
using System.Text.Json;
using System.Xml.Linq;
using Crawler.Host;
using Crawler.Host.Cli;
using Microsoft.AspNetCore.Hosting.Server;
using Microsoft.AspNetCore.Hosting.Server.Features;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Xunit;

namespace Crawler.Tests.Integration;

public sealed class HostCliIntegrationTests : IDisposable
{
    private readonly string _tempRoot;

    public HostCliIntegrationTests()
    {
        _tempRoot = Path.Combine(Path.GetTempPath(), $"crawler-cli-int-{Guid.NewGuid():N}");
        Directory.CreateDirectory(_tempRoot);
    }

    public void Dispose()
    {
        if (Directory.Exists(_tempRoot))
        {
            Directory.Delete(_tempRoot, recursive: true);
        }
    }

    [Fact]
    public async Task Cli_Doctor_VerifiesDotNet11Runtime_StoreWritability_AndCapabilities()
    {
        var storeDir = Path.Combine(_tempRoot, "doctor-store");
        var (exitCode, stdout, _) = await RunCliInProcessAsync(["doctor", "--store", storeDir]);

        Assert.Equal(CliJsonOutput.ExitSuccess, exitCode);
        using var doc = JsonDocument.Parse(stdout);
        Assert.True(doc.RootElement.GetProperty("ok").GetBoolean());
        Assert.Equal("doctor", doc.RootElement.GetProperty("command").GetString());

        var checks = doc.RootElement.GetProperty("checks").EnumerateArray().ToList();
        Assert.Equal(3, checks.Count);
        Assert.All(checks, static c => Assert.True(c.GetProperty("ok").GetBoolean()));
    }

    [Fact]
    public async Task Cli_NewSpider_BuildPack_Install_List_Activate_Test_Drain_Unload_EndToEnd()
    {
        var repoRoot = FindRepositoryRoot();
        var workspaceDir = Path.Combine(_tempRoot, "workspace");
        var packOutDir = Path.Combine(_tempRoot, "packed");
        var storeDir = Path.Combine(_tempRoot, "store");
        var untouchedStoreDir = Path.Combine(_tempRoot, "untouched-store");
        Directory.CreateDirectory(workspaceDir);

        // 1. crawler new spider DemoCatalog --output <workspace> --sdk-root <repoRoot>
        var (newCode, newJson, _) = await RunCliInProcessAsync(
            ["new", "spider", "DemoCatalog", "--output", workspaceDir, "--sdk-root", repoRoot]);
        Assert.Equal(CliJsonOutput.ExitSuccess, newCode);

        using var newDoc = JsonDocument.Parse(newJson);
        Assert.True(newDoc.RootElement.GetProperty("ok").GetBoolean());
        var csprojPath = newDoc.RootElement.GetProperty("projectFile").GetString()!;
        var fixturePath = newDoc.RootElement.GetProperty("sampleFixtureFile").GetString()!;
        var packageId = newDoc.RootElement.GetProperty("packageId").GetString()!;
        var spiderId = newDoc.RootElement.GetProperty("spiderId").GetString()!;

        Assert.True(File.Exists(csprojPath));
        Assert.True(File.Exists(newDoc.RootElement.GetProperty("spiderSourceFile").GetString()!));
        Assert.True(File.Exists(newDoc.RootElement.GetProperty("manifestFile").GetString()!));
        Assert.True(File.Exists(newDoc.RootElement.GetProperty("configSchemaFile").GetString()!));
        Assert.True(File.Exists(fixturePath));
        Assert.True(File.Exists(newDoc.RootElement.GetProperty("launchSettingsFile").GetString()!));

        // 2. crawler pack --project <csproj> --configuration Release --output <packOutDir>
        var (packCode, packJson, _) = await RunCliInProcessAsync(
            ["pack", "--project", csprojPath, "--configuration", "Release", "--output", packOutDir]);
        Assert.True(packCode == CliJsonOutput.ExitSuccess, $"crawler pack failed ({packCode}): {packJson}");

        using var packDoc = JsonDocument.Parse(packJson);
        Assert.True(packDoc.RootElement.GetProperty("ok").GetBoolean());
        var archivePath = packDoc.RootElement.GetProperty("archivePath").GetString()!;
        var packedHash = packDoc.RootElement.GetProperty("contentHash").GetString()!;
        Assert.True(File.Exists(archivePath));
        Assert.Equal(64, packedHash.Length);

        // 2b. Verify ad-hoc `crawler test --package <archive>` runs cleanly WITHOUT polluting formal --store (OC-09)!
        var (adhocCode, adhocJson, _) = await RunCliInProcessAsync(
            ["test", "--package", archivePath, "--spider", spiderId, "--operation", "item.fetch", "--input", fixturePath, "--store", untouchedStoreDir]);
        Assert.True(adhocCode == CliJsonOutput.ExitSuccess, $"ad-hoc test failed: {adhocJson}");
        Assert.False(Directory.Exists(Path.Combine(untouchedStoreDir, "packages")));

        // 2c. Failed `crawler test --package <archive>` (nonexistent operation) returns exit 1 without polluting formal store (OC-09)!
        var (failTestCode, failTestJson, _) = await RunCliInProcessAsync(
            ["test", "--package", archivePath, "--spider", spiderId, "--operation", "missing.op", "--input", fixturePath, "--store", untouchedStoreDir]);
        Assert.Equal(CliJsonOutput.ExitRuntimeError, failTestCode);
        using (var failDoc = JsonDocument.Parse(failTestJson))
        {
            Assert.False(failDoc.RootElement.GetProperty("ok").GetBoolean());
        }

        Assert.False(Directory.Exists(Path.Combine(untouchedStoreDir, "packages")));

        // 3. crawler install <archivePath> --store <storeDir>
        var (installCode, installJson, _) = await RunCliInProcessAsync(
            ["install", archivePath, "--store", storeDir]);
        Assert.True(installCode == CliJsonOutput.ExitSuccess, $"crawler install failed ({installCode}): {installJson}");

        using var installDoc = JsonDocument.Parse(installJson);
        Assert.True(installDoc.RootElement.GetProperty("ok").GetBoolean());
        Assert.Equal(packedHash, installDoc.RootElement.GetProperty("contentHash").GetString());
        Assert.Equal("Validated", installDoc.RootElement.GetProperty("state").GetString());

        // 4. crawler list --store <storeDir>
        var (listCode, listJson, _) = await RunCliInProcessAsync(["list", "--store", storeDir]);
        Assert.Equal(CliJsonOutput.ExitSuccess, listCode);

        using var listDoc = JsonDocument.Parse(listJson);
        Assert.True(listDoc.RootElement.GetProperty("ok").GetBoolean());
        Assert.Equal(1, listDoc.RootElement.GetProperty("count").GetInt32());
        var listedPkg = listDoc.RootElement.GetProperty("packages")[0];
        Assert.Equal(packageId, listedPkg.GetProperty("packageId").GetString());
        Assert.Equal(packedHash, listedPkg.GetProperty("contentHash").GetString());

        // 5. crawler activate <packageId> 1.0.0 --store <storeDir>
        var (actCode, actJson, _) = await RunCliInProcessAsync(
            ["activate", packageId, "1.0.0", "--store", storeDir]);
        Assert.True(actCode == CliJsonOutput.ExitSuccess, $"crawler activate failed ({actCode}): {actJson}");

        using var actDoc = JsonDocument.Parse(actJson);
        Assert.True(actDoc.RootElement.GetProperty("ok").GetBoolean());
        Assert.Equal("Active", actDoc.RootElement.GetProperty("state").GetString());

        // 6. crawler test --spider <spiderId> --operation item.fetch --input <fixture> --store <storeDir>
        var (testCode, testJson, _) = await RunCliInProcessAsync(
            ["test", "--spider", spiderId, "--operation", "item.fetch", "--input", fixturePath, "--store", storeDir]);
        Assert.True(testCode == CliJsonOutput.ExitSuccess, $"crawler test failed ({testCode}): {testJson}");

        using var testDoc = JsonDocument.Parse(testJson);
        Assert.True(testDoc.RootElement.GetProperty("ok").GetBoolean());
        Assert.Equal(1, testDoc.RootElement.GetProperty("resultCount").GetInt32());
        var preview = testDoc.RootElement.GetProperty("results")[0].GetProperty("payloadPreview").GetString()!;
        Assert.Contains("sample-001", preview, StringComparison.Ordinal);

        // 7. crawler drain <packageId> 1.0.0 --store <storeDir>
        var (drainCode, drainJson, _) = await RunCliInProcessAsync(
            ["drain", packageId, "1.0.0", "--store", storeDir]);
        Assert.Equal(CliJsonOutput.ExitSuccess, drainCode);
        using var drainDoc = JsonDocument.Parse(drainJson);
        Assert.Equal("Draining", drainDoc.RootElement.GetProperty("state").GetString());

        // 8. crawler unload <packageId> 1.0.0 --store <storeDir>
        var (unloadCode, unloadJson, _) = await RunCliInProcessAsync(
            ["unload", packageId, "1.0.0", "--store", storeDir]);
        Assert.Equal(CliJsonOutput.ExitSuccess, unloadCode);
        using var unloadDoc = JsonDocument.Parse(unloadJson);
        Assert.Equal("Unloaded", unloadDoc.RootElement.GetProperty("state").GetString());
    }

    [Fact]
    public async Task Cli_Security_XmlEscaping_InvalidNamesAndConfig_AndCredentialRedaction()
    {
        var storeDir = Path.Combine(_tempRoot, "sec-store");

        // 1. --sdk-root containing XML special character '&' produces valid XML-escaped .csproj (OC-03).
        var fakeSdkWithAmp = Path.Combine(_tempRoot, "sdk&amp-dir");
        Directory.CreateDirectory(Path.Combine(fakeSdkWithAmp, "src", "Crawler.Abstractions"));
        Directory.CreateDirectory(Path.Combine(fakeSdkWithAmp, "src", "Crawler.Sdk"));
        Directory.CreateDirectory(Path.Combine(fakeSdkWithAmp, "src", "Crawler.Generators"));
        await File.WriteAllTextAsync(Path.Combine(fakeSdkWithAmp, "src", "Crawler.Abstractions", "Crawler.Abstractions.csproj"), "<Project />");
        await File.WriteAllTextAsync(Path.Combine(fakeSdkWithAmp, "src", "Crawler.Sdk", "Crawler.Sdk.csproj"), "<Project />");
        await File.WriteAllTextAsync(Path.Combine(fakeSdkWithAmp, "src", "Crawler.Generators", "Crawler.Generators.csproj"), "<Project />");

        var scaffoldOut = Path.Combine(_tempRoot, "amp-out");
        var (ampCode, ampJson, _) = await RunCliInProcessAsync(
            ["new", "spider", "SafeCatalog", "--output", scaffoldOut, "--sdk-root", fakeSdkWithAmp]);
        Assert.Equal(CliJsonOutput.ExitSuccess, ampCode);
        using (var ampDoc = JsonDocument.Parse(ampJson))
        {
            var generatedCsproj = ampDoc.RootElement.GetProperty("projectFile").GetString()!;
            var rawXml = await File.ReadAllTextAsync(generatedCsproj);
            Assert.Contains("&amp;", rawXml, StringComparison.Ordinal);
            var parsedXml = XDocument.Parse(rawXml); // Must parse cleanly as valid XML!
            Assert.NotNull(parsedXml.Root);
        }

        // 2. Reject invalid scaffold project names (trailing underscore/dot, consecutive separators, Windows reserved device names) with exit code 2 (OC-03).
        foreach (var badName in new[] { "Bad_", "Bad.", "Bad__Name", "Bad._Name", "CON", "aux.test" })
        {
            var (badNameCode, badNameJson, _) = await RunCliInProcessAsync(
                ["new", "spider", badName, "--output", Path.Combine(_tempRoot, "bad-names")]);
            Assert.Equal(CliJsonOutput.ExitInvalidArguments, badNameCode);
            using var doc = JsonDocument.Parse(badNameJson);
            Assert.False(doc.RootElement.GetProperty("ok").GetBoolean());
        }

        // 3. Reject traversal --configuration "../../evil" with exit code 2 (OC-03).
        var (badCfgCode, badCfgJson, _) = await RunCliInProcessAsync(
            ["pack", "--project", _tempRoot, "--configuration", "../../evil", "--output", _tempRoot]);
        Assert.Equal(CliJsonOutput.ExitInvalidArguments, badCfgCode);
        using (var doc = JsonDocument.Parse(badCfgJson))
        {
            Assert.False(doc.RootElement.GetProperty("ok").GetBoolean());
            Assert.Equal("INVALID_ARGUMENTS", doc.RootElement.GetProperty("code").GetString());
        }

        // 4. Invalid args -> exit code 2; corrupt .spider -> exit code 1.
        var (badArgsCode, badArgsJson, _) = await RunCliInProcessAsync(["install"]);
        Assert.Equal(CliJsonOutput.ExitInvalidArguments, badArgsCode);
        using (var doc = JsonDocument.Parse(badArgsJson))
        {
            Assert.False(doc.RootElement.GetProperty("ok").GetBoolean());
            Assert.Equal("INVALID_ARGUMENTS", doc.RootElement.GetProperty("code").GetString());
        }

        var corruptFile = Path.Combine(_tempRoot, "bad.spider");
        await File.WriteAllBytesAsync(corruptFile, "NOT_A_ZIP"u8.ToArray());
        var (corruptCode, corruptJson, _) = await RunCliInProcessAsync(["install", corruptFile, "--store", storeDir]);
        Assert.Equal(CliJsonOutput.ExitRuntimeError, corruptCode);
        using (var doc = JsonDocument.Parse(corruptJson))
        {
            Assert.False(doc.RootElement.GetProperty("ok").GetBoolean());
            Assert.Equal("INSTALL_FAILED", doc.RootElement.GetProperty("code").GetString());
        }

        // 5. Credential-bearing --endpoint MUST be redacted in CLI JSON output (OC-09).
        var (credCode, credJson, _) = await RunCliInProcessAsync(
            ["status", "--run", "r-1", "--endpoint", "http://admin:SuperSecretPass99@127.0.0.1:1"]);
        Assert.Equal(CliJsonOutput.ExitRuntimeError, credCode);
        Assert.DoesNotContain("SuperSecretPass99", credJson, StringComparison.Ordinal);
        Assert.DoesNotContain("admin:SuperSecretPass99", credJson, StringComparison.Ordinal);
    }

    [Fact]
    public async Task Cli_Serve_HealthReady_Returns200WhenHealthy_And503WhenStopping()
    {
        var storeDir = Path.Combine(_tempRoot, "serve-store");
        await using var app = CrawlerCliApplication.BuildServeWebApplication(
            role: "all",
            urls: "http://127.0.0.1:0",
            storePath: storeDir);

        await app.StartAsync();
        try
        {
            var server = app.Services.GetRequiredService<IServer>();
            var addresses = server.Features.Get<IServerAddressesFeature>()!.Addresses;
            var baseUrl = Assert.Single(addresses);

            using var client = new HttpClient { BaseAddress = new Uri(baseUrl) };

            var liveResp = await client.GetAsync("/health/live");
            Assert.Equal(HttpStatusCode.OK, liveResp.StatusCode);

            var readyResp = await client.GetAsync("/health/ready");
            Assert.Equal(HttpStatusCode.OK, readyResp.StatusCode);

            var capResp = await client.GetAsync("/v1/capabilities");
            Assert.Equal(HttpStatusCode.OK, capResp.StatusCode);

            // Trigger ApplicationStopping while delaying shutdown slightly via a stopping callback,
            // proving /health/ready immediately flips to HTTP 503 Service Unavailable (OC-09)!
            var lifetime = app.Services.GetRequiredService<IHostApplicationLifetime>();
            using var stoppingGate = new ManualResetEventSlim(false);
            using var inStoppingCallback = new ManualResetEventSlim(false);
            using var reg = lifetime.ApplicationStopping.Register(() =>
            {
                inStoppingCallback.Set();
                stoppingGate.Wait(TimeSpan.FromSeconds(5));
            });

            var stopTask = Task.Run(() => lifetime.StopApplication());
            Assert.True(inStoppingCallback.Wait(TimeSpan.FromSeconds(5)));

            try
            {
                var stoppingReadyResp = await client.GetAsync("/health/ready");
                Assert.Equal(HttpStatusCode.ServiceUnavailable, stoppingReadyResp.StatusCode);
            }
            finally
            {
                stoppingGate.Set();
                await stopTask;
            }
        }
        finally
        {
            await app.StopAsync();
        }
    }

    [Fact]
    public async Task Cli_OutOfProcess_DotnetExec_Doctor_SucceedsWithJsonOutput()
    {
        var storeDir = Path.Combine(_tempRoot, "oop-store");
        var hostDllPath = HostAssemblyMarker.Assembly.Location;
        Assert.True(File.Exists(hostDllPath));

        var dotnetExe = ResolveDotnetExecutable();
        var psi = new ProcessStartInfo(dotnetExe)
        {
            RedirectStandardOutput = true,
            RedirectStandardError = true,
            UseShellExecute = false,
            CreateNoWindow = true,
        };
        psi.ArgumentList.Add(hostDllPath);
        psi.ArgumentList.Add("doctor");
        psi.ArgumentList.Add("--store");
        psi.ArgumentList.Add(storeDir);

        using var process = Process.Start(psi);
        Assert.NotNull(process);

        var stdout = await process!.StandardOutput.ReadToEndAsync();
        var stderr = await process.StandardError.ReadToEndAsync();
        await process.WaitForExitAsync();

        Assert.True(process.ExitCode == 0, $"Out-of-process doctor exited {process.ExitCode}. stdout={stdout} stderr={stderr}");
        using var doc = JsonDocument.Parse(stdout);
        Assert.True(doc.RootElement.GetProperty("ok").GetBoolean());
        Assert.Equal("doctor", doc.RootElement.GetProperty("command").GetString());
    }

    private static async Task<(int ExitCode, string Stdout, string Stderr)> RunCliInProcessAsync(string[] args)
    {
        using var stdout = new StringWriter();
        using var stderr = new StringWriter();
        var exitCode = await CrawlerCliApplication.RunAsync(args, stdout, stderr);
        return (exitCode, stdout.ToString(), stderr.ToString());
    }

    private static string ResolveDotnetExecutable()
    {
        var exeName = OperatingSystem.IsWindows() ? "dotnet.exe" : "dotnet";
        var dotnetRoot = Environment.GetEnvironmentVariable("DOTNET_ROOT");
        if (!string.IsNullOrWhiteSpace(dotnetRoot))
        {
            var candidate = Path.Combine(dotnetRoot, exeName);
            if (File.Exists(candidate))
            {
                return candidate;
            }
        }

        if (!string.IsNullOrWhiteSpace(Environment.ProcessPath) &&
            string.Equals(Path.GetFileName(Environment.ProcessPath), exeName, StringComparison.OrdinalIgnoreCase))
        {
            return Environment.ProcessPath;
        }

        return "dotnet";
    }

    private static string FindRepositoryRoot()
    {
        var current = new DirectoryInfo(AppContext.BaseDirectory);
        while (current is not null)
        {
            if (File.Exists(Path.Combine(current.FullName, "Crawler.Framework.slnx")))
            {
                return current.FullName;
            }

            current = current.Parent;
        }

        throw new InvalidOperationException($"Could not locate Crawler.Framework.slnx from '{AppContext.BaseDirectory}'.");
    }
}
