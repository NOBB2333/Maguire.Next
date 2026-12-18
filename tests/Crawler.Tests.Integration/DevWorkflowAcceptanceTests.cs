using System.Globalization;
using System.Text;
using System.Text.Json;
using Crawler.Abstractions.Identifiers;
using Crawler.Abstractions.Ports;
using Crawler.Benchmarks.WorkloadServer;
using Crawler.Host.Cli;
using Crawler.Hosting.ControlPlane;
using Crawler.Hosting.Plugins.Lifecycle;
using Crawler.Hosting.Plugins.Packaging;
using Crawler.Sdk.Client;
using Microsoft.AspNetCore.Hosting.Server;
using Microsoft.AspNetCore.Hosting.Server.Features;
using Microsoft.Extensions.DependencyInjection;
using Xunit;
using Xunit.Abstractions;

namespace Crawler.Tests.Integration;

public sealed class DevWorkflowAcceptanceTests : IDisposable
{
    private readonly ITestOutputHelper _output;
    private readonly string _tempRoot;

    public DevWorkflowAcceptanceTests(ITestOutputHelper output)
    {
        _output = output;
        _tempRoot = Path.Combine(Path.GetTempPath(), $"crawler-d07-int-{Guid.NewGuid():N}");
        Directory.CreateDirectory(_tempRoot);
    }

    public void Dispose()
    {
        try
        {
            if (Directory.Exists(_tempRoot))
            {
                Directory.Delete(_tempRoot, recursive: true);
            }
        }
        catch
        {
            // Best-effort temp cleanup.
        }
    }

    [Fact]
    public async Task D07_Scaffold_BuildSyncV1_IncrementalEditV2_ProdUnaffected_CompileErrorPreservesV2_AndCleanUnload()
    {
        await using var workload = await WorkloadServerApp.StartAsync(new WorkloadServerOptions());
        var workloadUrl = workload.BaseAddress.ToString().TrimEnd('/');
        var expectedGolden1 = WorkloadGoldenData.GetCatalogItem(1);

        var repoRoot = FindRepositoryRoot();
        var prodWorkspace = Path.Combine(_tempRoot, "prod-spider-src");
        var prodPackOut = Path.Combine(_tempRoot, "prod-packed");
        var devWorkspace = Path.Combine(_tempRoot, "dev-spider-src");
        var hostStore = Path.Combine(_tempRoot, "d07-host-store");
        Directory.CreateDirectory(prodWorkspace);
        Directory.CreateDirectory(prodPackOut);
        Directory.CreateDirectory(devWorkspace);
        Directory.CreateDirectory(hostStore);

        // 1. Build, pack, install, and activate a FORMAL production Spider v1.0.0 ("d07prod") on the live Host!
        var (prodSpiderId, prodArchivePath) = await BuildFormalProdSpiderAsync(prodWorkspace, prodPackOut, repoRoot);

        await using var app = CrawlerCliApplication.BuildServeWebApplication(new CrawlerCliApplication.ServeHostOptions
        {
            Role = "all",
            Storage = "sqlite",
            ConnectionString = Path.Combine(hostStore, "d07-host.db"),
            Urls = "http://127.0.0.1:0",
            StorePath = hostStore,
            EnableAuthentication = true,
            AuthTokens =
            [
                new ConfiguredTenantToken("tok-dev-a", "tenant-dev-a", "dev-alice", IsOperator: false),
                new ConfiguredTenantToken("tok-dev-b", "tenant-dev-b", "dev-bob", IsOperator: false),
                new ConfiguredTenantToken("tok-dev-ops", "ops", "admin", IsOperator: true),
            ],
            AllowedLoopbackTargetPorts = [workload.Port],
            WorkerId = "d07-dev-host-1",
        });

        var lifecycle = app.Services.GetRequiredService<PluginLifecycleManager>();
        await lifecycle.InitializeFromStoreAsync();
        var installedProd = await lifecycle.RegisterVersionAsync(prodArchivePath);
        await lifecycle.LoadVersionAsync(installedProd.VersionKey);
        await lifecycle.ActivateVersionAsync(installedProd.VersionKey);

        await app.StartAsync();
        try
        {
            var hostUrl = new Uri(app.Services.GetRequiredService<IServer>().Features.Get<IServerAddressesFeature>()!.Addresses.Single());
            using var clientA = new CrawlerRemoteHttpClient(hostUrl, "tok-dev-a", TimeSpan.FromSeconds(30));
            using var clientB = new CrawlerRemoteHttpClient(hostUrl, "tok-dev-b", TimeSpan.FromSeconds(30));

            // Baseline: formal production Spider v1.0.0 works cleanly via /invoke!
            var prodBefore = await clientA.InvokeOperationAsync(
                prodSpiderId,
                "prod.query",
                new RemoteInvokeRequest(Input: new { baseUrl = workloadUrl }, WaitTimeoutMs: 10_000));
            Assert.Equal(200, prodBefore.StatusCode);
            Assert.Equal("Succeeded", prodBefore.TaskState);
            Assert.Equal("prod-v1-live", prodBefore.Result!.Value.GetProperty("channel").GetString());
            Assert.Equal(expectedGolden1.Sku, prodBefore.Result!.Value.GetProperty("firstSku").GetString());

            // 2. Scaffold a brand-new temp Spider project for cloud-dev inner loop via SpiderProjectScaffolder!
            var devScaffold = SpiderProjectScaffolder.CreateSpiderProject("D07DevCatalog", devWorkspace, localFrameworkRepoRoot: repoRoot);
            await WriteDevSpiderSourceAsync(devScaffold, releaseTag: "dev-v1", note: "initial-sync");

            var devRunner = new DevWorkflowRunner(new DevWorkflowOptions
            {
                ProjectPath = devScaffold.ProjectFilePath,
                Endpoint = hostUrl,
                BearerToken = "tok-dev-a",
                Configuration = "Debug",
            });

            // 3. Create isolated DevelopmentSession & execute initial sync cycle (v1).
            var sessionId = await devRunner.EnsureSessionAsync(clientA);
            Assert.False(string.IsNullOrWhiteSpace(sessionId));

            var cycle1 = await devRunner.RunSyncCycleAsync(clientA, sessionId);
            Assert.True(cycle1.Succeeded, $"Initial dev sync failed: {cycle1.ErrorMessage} {cycle1.CompilerDiagnostics}");
            Assert.True(cycle1.BuildSucceeded);
            Assert.True(cycle1.UploadSucceeded);
            Assert.False(string.IsNullOrWhiteSpace(cycle1.DevVersion));
            Assert.False(string.IsNullOrWhiteSpace(cycle1.ContentHash));
            Assert.True(cycle1.BuildMs > 0);
            Assert.True(cycle1.PackMs > 0);
            Assert.True(cycle1.SyncMs >= 0);
            Assert.True(cycle1.LoadMs >= 0);

            _output.WriteLine(
                $"D07 Cycle 1 (cold Debug build): version={cycle1.DevVersion} buildMs={cycle1.BuildMs:F1} packMs={cycle1.PackMs:F1} syncMs={cycle1.SyncMs:F1} loadMs={cycle1.LoadMs:F1} totalMs={cycle1.TotalMs:F1}");

            // Invoke dev session v1 against live WorkloadServerApp!
            var devInvoke1 = await clientA.InvokeDevSessionAsync(
                sessionId,
                devScaffold.SpiderId,
                "item.fetch",
                new { baseUrl = workloadUrl });
            Assert.Equal("Succeeded", devInvoke1.Outcome);
            var devRes1 = Assert.Single(devInvoke1.Results);
            Assert.Equal("dev-v1", devRes1.GetProperty("releaseTag").GetString());
            Assert.Equal("initial-sync", devRes1.GetProperty("note").GetString());
            Assert.Equal(expectedGolden1.Sku, devRes1.GetProperty("firstSku").GetString());

            // 4. Edit C# method in temp Spider project -> incremental rebuild & sync (v2, uses --no-restore fast path!).
            await WriteDevSpiderSourceAsync(devScaffold, releaseTag: "dev-v2-edited", note: "incremental-hot-edit");

            var cycle2 = await devRunner.RunSyncCycleAsync(clientA, sessionId);
            Assert.True(cycle2.Succeeded, $"Incremental v2 dev sync failed: {cycle2.ErrorMessage} {cycle2.CompilerDiagnostics}");
            Assert.True(cycle2.BuildSucceeded);
            Assert.True(cycle2.UploadSucceeded);
            Assert.NotEqual(cycle1.DevVersion, cycle2.DevVersion);
            Assert.NotEqual(cycle1.ContentHash, cycle2.ContentHash);

            _output.WriteLine(
                $"D07 Cycle 2 (incremental --no-restore): version={cycle2.DevVersion} buildMs={cycle2.BuildMs:F1} packMs={cycle2.PackMs:F1} syncMs={cycle2.SyncMs:F1} loadMs={cycle2.LoadMs:F1} totalMs={cycle2.TotalMs:F1}");

            var devInvoke2 = await clientA.InvokeDevSessionAsync(
                sessionId,
                devScaffold.SpiderId,
                "item.fetch",
                new { baseUrl = workloadUrl });
            Assert.Equal("Succeeded", devInvoke2.Outcome);
            var devRes2 = Assert.Single(devInvoke2.Results);
            Assert.Equal("dev-v2-edited", devRes2.GetProperty("releaseTag").GetString());
            Assert.Equal("incremental-hot-edit", devRes2.GetProperty("note").GetString());
            Assert.Equal(expectedGolden1.Sku, devRes2.GetProperty("firstSku").GetString());

            // 5. Verify production Spider route & formal catalog are 100% UNAFFECTED (zero dev pollution!).
            var prodMid = await clientA.InvokeOperationAsync(
                prodSpiderId,
                "prod.query",
                new RemoteInvokeRequest(Input: new { baseUrl = workloadUrl }, WaitTimeoutMs: 10_000));
            Assert.Equal("Succeeded", prodMid.TaskState);
            Assert.Equal("prod-v1-live", prodMid.Result!.Value.GetProperty("channel").GetString());

            var formalCatalog = await clientA.ListSpidersAsync();
            Assert.DoesNotContain(formalCatalog, s => string.Equals(s.SpiderId, devScaffold.SpiderId, StringComparison.Ordinal));
            Assert.Contains(formalCatalog, s => string.Equals(s.SpiderId, prodSpiderId, StringComparison.Ordinal));

            // 6. Inject deliberate C# compile error -> verify raw Roslyn/MSBuild compiler diagnostics returned
            //    AND previous working dev version (v2) remains live & callable!
            var brokenCode = """
namespace D07DevCatalog.Spider;

public sealed class BrokenSpider
{
    public void BrokenMethod(
    {
        int x = "not_an_int";
        undefinedSymbol.Call();
    }
}
""";
            await File.WriteAllTextAsync(devScaffold.SpiderSourceFilePath, brokenCode, new UTF8Encoding(false));

            var failedCycle = await devRunner.RunSyncCycleAsync(clientA, sessionId);
            Assert.False(failedCycle.Succeeded);
            Assert.False(failedCycle.BuildSucceeded);
            Assert.False(failedCycle.UploadSucceeded);
            Assert.True(failedCycle.PreviousVersionPreserved);
            Assert.False(string.IsNullOrWhiteSpace(failedCycle.CompilerDiagnostics));
            Assert.Contains("CS", failedCycle.CompilerDiagnostics!, StringComparison.Ordinal);

            // Previous working v2 dev version MUST STILL be live and return "dev-v2-edited"!
            var devInvokeAfterError = await clientA.InvokeDevSessionAsync(
                sessionId,
                devScaffold.SpiderId,
                "item.fetch",
                new { baseUrl = workloadUrl });
            Assert.Equal("Succeeded", devInvokeAfterError.Outcome);
            var preservedRes = Assert.Single(devInvokeAfterError.Results);
            Assert.Equal("dev-v2-edited", preservedRes.GetProperty("releaseTag").GetString());

            // 7. Cross-tenant isolation on dev sessions: Tenant B MUST receive 403 Forbidden!
            var crossInvokeEx = await Assert.ThrowsAsync<CrawlerRemoteApiException>(() =>
                clientB.InvokeDevSessionAsync(sessionId, devScaffold.SpiderId, "item.fetch", new { baseUrl = workloadUrl }).AsTask());
            Assert.Equal(403, crossInvokeEx.ResponseStatusCode);

            var crossDeleteEx = await Assert.ThrowsAsync<CrawlerRemoteApiException>(() =>
                clientB.CloseDevSessionAsync(sessionId).AsTask());
            Assert.Equal(403, crossDeleteEx.ResponseStatusCode);

            // 8. Exercise `crawler dev --once` CLI path after restoring valid v3 code!
            await WriteDevSpiderSourceAsync(devScaffold, releaseTag: "dev-v3-cli", note: "cli-once");
            using (var cliOut = new StringWriter())
            using (var cliErr = new StringWriter())
            {
                var cliExit = await CrawlerCliApplication.RunAsync(
                    [
                        "dev",
                        "--project", devScaffold.ProjectFilePath,
                        "--endpoint", hostUrl.ToString().TrimEnd('/'),
                        "--token", "tok-dev-a",
                        "--session", sessionId,
                        "--once",
                        "--spider", devScaffold.SpiderId,
                        "--operation", "item.fetch",
                        "--input", JsonSerializer.Serialize(new { baseUrl = workloadUrl }),
                    ],
                    cliOut,
                    cliErr);
                Assert.True(cliExit == CliJsonOutput.ExitSuccess, $"crawler dev --once failed ({cliExit}): {cliOut} {cliErr}");
                using var cliDoc = JsonDocument.Parse(cliOut.ToString());
                var root = cliDoc.RootElement;
                Assert.True(root.GetProperty("ok").GetBoolean());
                Assert.Equal("dev", root.GetProperty("command").GetString());
                Assert.True(root.GetProperty("timings").GetProperty("buildMs").GetDouble() > 0);
                Assert.True(root.GetProperty("timings").GetProperty("packMs").GetDouble() > 0);
                Assert.Equal("Succeeded", root.GetProperty("invoke").GetProperty("outcome").GetString());
            }

            // 9. WP09-13: Modify .csproj (LastWriteTimeUtc > obj/project.assets.json) -> triggers restore cleanly!
            var csprojText = await File.ReadAllTextAsync(devScaffold.ProjectFilePath);
            var stampedCsproj = csprojText.Replace(
                "</Project>",
                "  <PropertyGroup><DevInnerLoopStamp>v4-restored</DevInnerLoopStamp></PropertyGroup>\n</Project>",
                StringComparison.Ordinal);
            await Task.Delay(50);
            await File.WriteAllTextAsync(devScaffold.ProjectFilePath, stampedCsproj, new UTF8Encoding(false));
            await WriteDevSpiderSourceAsync(devScaffold, releaseTag: "dev-v4-csproj", note: "csproj-restored");

            var cycle4 = await devRunner.RunSyncCycleAsync(clientA, sessionId);
            Assert.True(cycle4.Succeeded, $"Csproj-edit restore cycle failed: {cycle4.ErrorMessage} {cycle4.CompilerDiagnostics}");
            var devInvoke4 = await clientA.InvokeDevSessionAsync(
                sessionId,
                devScaffold.SpiderId,
                "item.fetch",
                new { baseUrl = workloadUrl });
            Assert.Equal("Succeeded", devInvoke4.Outcome);
            Assert.Equal("dev-v4-csproj", Assert.Single(devInvoke4.Results).GetProperty("releaseTag").GetString());

            // 10. WP09-15: Exercise WatchAsync live file edit -> automatically triggers a second sync cycle!
            var watchCycles = new List<DevSyncCycleResult>();
            var initialWatchDone = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var secondWatchDone = new TaskCompletionSource<DevSyncCycleResult>(TaskCreationOptions.RunContinuationsAsynchronously);
            using (var watchCts = new CancellationTokenSource(TimeSpan.FromSeconds(45)))
            {
                var watchTask = devRunner.WatchAsync(
                    clientA,
                    sessionId,
                    cycle =>
                    {
                        lock (watchCycles)
                        {
                            watchCycles.Add(cycle);
                            if (watchCycles.Count == 1)
                            {
                                initialWatchDone.TrySetResult();
                            }
                            else if (watchCycles.Count >= 2)
                            {
                                secondWatchDone.TrySetResult(cycle);
                            }
                        }
                    },
                    watchCts.Token);

                await initialWatchDone.Task.WaitAsync(TimeSpan.FromSeconds(25));
                await Task.Delay(150); // Ensure FileSystemWatcher is armed before live file edit.
                await WriteDevSpiderSourceAsync(devScaffold, releaseTag: "dev-v5-watched", note: "live-watch-sync");

                var watchedCycle = await secondWatchDone.Task.WaitAsync(TimeSpan.FromSeconds(30));
                Assert.True(watchedCycle.Succeeded, $"WatchAsync cycle failed: {watchedCycle.ErrorMessage} {watchedCycle.CompilerDiagnostics}");
                await watchCts.CancelAsync();
                await watchTask;
            }

            var devInvoke5 = await clientA.InvokeDevSessionAsync(
                sessionId,
                devScaffold.SpiderId,
                "item.fetch",
                new { baseUrl = workloadUrl });
            Assert.Equal("Succeeded", devInvoke5.Outcome);
            Assert.Equal("dev-v5-watched", Assert.Single(devInvoke5.Results).GetProperty("releaseTag").GetString());

            // 11. Cleanly close dev session -> dev ALCs unloaded & subsequent invoke returns 404!
            await clientA.CloseDevSessionAsync(sessionId);
            var afterCloseEx = await Assert.ThrowsAsync<CrawlerRemoteApiException>(() =>
                clientA.InvokeDevSessionAsync(sessionId, devScaffold.SpiderId, "item.fetch", new { baseUrl = workloadUrl }).AsTask());
            Assert.Equal(404, afterCloseEx.ResponseStatusCode);
        }
        finally
        {
            await app.StopAsync();
        }
    }

    private static async Task WriteDevSpiderSourceAsync(ScaffoldedSpiderProject scaffold, string releaseTag, string note)
    {
        var source = $$"""
using System.Text.Json;
using Crawler.Abstractions.Execution;
using Crawler.Sdk.Attributes;
using Crawler.Sdk.Context;
using Crawler.Sdk.Http;
using Crawler.Sdk.Spiders;

namespace {{scaffold.AssemblyName}};

public sealed record DevFetchInput(string BaseUrl);
public sealed record DevFetchOutput(string ReleaseTag, string Note, string FirstSku);

[Spider("{{scaffold.SpiderId}}", Version = "1.0.0", Description = "D07 isolated dev spider", Capabilities = ["http"])]
public sealed class D07DevCatalogSpider : global::Crawler.Sdk.Spiders.Spider
{
    [SpiderOperation("item.fetch", SchemaVersion = 1, IsPublic = true, Idempotency = IdempotencyClass.SafeIdempotent)]
    public async ValueTask<DevFetchOutput> FetchAsync(DevFetchInput input, CrawlContext ctx, CancellationToken ct)
    {
        var url = $"{input.BaseUrl.TrimEnd('/')}/api/catalog?cursor=0&pageSize=1";
        var doc = await ctx.Http.SendJsonAsync<JsonElement>(Request.Get("src-dev", url), ct: ct).ConfigureAwait(false);
        var sku = doc.GetProperty("items")[0].GetProperty("sku").GetString()!;
        return new DevFetchOutput("{{releaseTag}}", "{{note}}", sku);
    }
}
""";
        await File.WriteAllTextAsync(scaffold.SpiderSourceFilePath, source, new UTF8Encoding(false));

        // Keep spider.json operations aligned (handlers empty).
        var manifest = SpiderManifestValidator.ParseAndValidateFile(scaffold.ManifestFilePath);
        Assert.True(manifest.IsValid);
        var updated = manifest.Manifest! with
        {
            Spiders =
            [
                new SpiderManifestEntry(
                    new SpiderId(scaffold.SpiderId),
                    Operations: ["item.fetch"],
                    Handlers: []),
            ],
        };
        await File.WriteAllTextAsync(
            scaffold.ManifestFilePath,
            SpiderManifestValidator.SerializeCanonical(updated) + "\n",
            new UTF8Encoding(false));
    }

    private static async Task<(string SpiderId, string ArchivePath)> BuildFormalProdSpiderAsync(
        string workspaceDir,
        string packOutDir,
        string repoRoot)
    {
        var scaffold = SpiderProjectScaffolder.CreateSpiderProject("D07Prod", workspaceDir, localFrameworkRepoRoot: repoRoot);
        var prodSource = $$"""
using System.Text.Json;
using Crawler.Abstractions.Execution;
using Crawler.Sdk.Attributes;
using Crawler.Sdk.Context;
using Crawler.Sdk.Http;
using Crawler.Sdk.Spiders;

namespace {{scaffold.AssemblyName}};

public sealed record ProdQueryInput(string BaseUrl);
public sealed record ProdQueryOutput(string Channel, string FirstSku);

[Spider("{{scaffold.SpiderId}}", Version = "1.0.0", Description = "D07 formal production spider", Capabilities = ["http"])]
public sealed class D07ProdSpider : global::Crawler.Sdk.Spiders.Spider
{
    [SpiderOperation("prod.query", SchemaVersion = 1, IsPublic = true, Idempotency = IdempotencyClass.SafeIdempotent)]
    public async ValueTask<ProdQueryOutput> QueryProdAsync(ProdQueryInput input, CrawlContext ctx, CancellationToken ct)
    {
        var url = $"{input.BaseUrl.TrimEnd('/')}/api/catalog?cursor=0&pageSize=1";
        var doc = await ctx.Http.SendJsonAsync<JsonElement>(Request.Get("src-prod", url), ct: ct).ConfigureAwait(false);
        var sku = doc.GetProperty("items")[0].GetProperty("sku").GetString()!;
        return new ProdQueryOutput("prod-v1-live", sku);
    }
}
""";
        await File.WriteAllTextAsync(scaffold.SpiderSourceFilePath, prodSource, new UTF8Encoding(false));

        var parsed = SpiderManifestValidator.ParseAndValidateFile(scaffold.ManifestFilePath);
        Assert.True(parsed.IsValid);
        var updated = parsed.Manifest! with
        {
            Spiders =
            [
                new SpiderManifestEntry(
                    new SpiderId(scaffold.SpiderId),
                    Operations: ["prod.query"],
                    Handlers: []),
            ],
        };
        await File.WriteAllTextAsync(
            scaffold.ManifestFilePath,
            SpiderManifestValidator.SerializeCanonical(updated) + "\n",
            new UTF8Encoding(false));

        using var sw = new StringWriter();
        using var err = new StringWriter();
        var code = await CrawlerCliApplication.RunAsync(
            ["pack", "--project", scaffold.ProjectFilePath, "--configuration", "Release", "--output", packOutDir],
            sw,
            err);
        Assert.True(code == CliJsonOutput.ExitSuccess, $"Prod spider pack failed ({code}): {sw} {err}");

        using var doc = JsonDocument.Parse(sw.ToString());
        return (scaffold.SpiderId, doc.RootElement.GetProperty("archivePath").GetString()!);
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
