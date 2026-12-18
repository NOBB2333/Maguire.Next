using System.Diagnostics;
using System.Globalization;
using System.IO.Compression;
using System.Net;
using System.Net.Http.Headers;
using System.Net.Http.Json;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using Crawler.Abstractions.ControlPlane;
using Crawler.Abstractions.Execution;
using Crawler.Abstractions.Identifiers;
using Crawler.Abstractions.Ports;
using Crawler.Abstractions.StateMachines;
using Crawler.Benchmarks.WorkloadServer;
using Crawler.Host;
using Crawler.Host.Cli;
using Crawler.Hosting.Api;
using Crawler.Hosting.ControlPlane;
using Crawler.Hosting.Plugins.Packaging;
using Crawler.Persistence.PostgreSql;
using Crawler.Persistence.Sqlite;
using Crawler.Sdk.Attributes;
using Crawler.Sdk.Client;
using Crawler.Sdk.Context;
using Crawler.Sdk.Http;
using Crawler.Sdk.Registration;
using Crawler.Sdk.Spiders;
using Google.Protobuf;
using Grpc.Core;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Hosting.Server;
using Microsoft.AspNetCore.Hosting.Server.Features;
using Microsoft.AspNetCore.Http;
using Microsoft.Extensions.DependencyInjection;
using Xunit;

namespace Crawler.Tests.Integration;

public sealed record PgCatalogInput(string BaseUrl, int Cursor = 0, int PageSize = 2, int DelayMs = 0, int FailUpToAttempt = 0);

public sealed record PgCatalogOutput(string FirstSku, string FirstTitle, decimal FirstPrice, int ItemCount, long AttemptEpoch);

[Spider("d09.pgcatalog", Version = "1.0.0", Description = "D09 PostgreSQL & Role-Separation acceptance spider", Capabilities = ["http"])]
public sealed class PgControlPlaneTestSpider : Spider
{
    [SpiderOperation("catalog.query", SchemaVersion = 1, IsPublic = true, Idempotency = IdempotencyClass.SafeIdempotent)]
    public async ValueTask<PgCatalogOutput> QueryCatalogAsync(PgCatalogInput input, CrawlContext ctx, CancellationToken ct)
    {
        if (input.DelayMs > 0)
        {
            await Task.Delay(input.DelayMs, ct).ConfigureAwait(false);
        }

        if (input.FailUpToAttempt > 0 && ctx.Attempt.Value <= input.FailUpToAttempt)
        {
            throw new InvalidOperationException($"Simulated permanent parse error on attempt {ctx.Attempt.Value}.");
        }

        var url = string.Create(
            CultureInfo.InvariantCulture,
            $"{input.BaseUrl.TrimEnd('/')}/api/catalog?cursor={input.Cursor}&pageSize={input.PageSize}");

        var doc = await ctx.Http.SendJsonAsync<JsonElement>(Request.Get("workload-pg", url), ct: ct).ConfigureAwait(false);
        var items = doc.GetProperty("items");
        var first = items[0];
        return new PgCatalogOutput(
            FirstSku: first.GetProperty("sku").GetString()!,
            FirstTitle: first.GetProperty("title").GetString()!,
            FirstPrice: first.GetProperty("price").GetDecimal(),
            ItemCount: items.GetArrayLength(),
            AttemptEpoch: ctx.Attempt.Value);
    }

    [SpiderOperation("internal.secret_op", SchemaVersion = 1, IsPublic = false, Idempotency = IdempotencyClass.SafeIdempotent)]
    public ValueTask<string> PrivateInternalOpAsync(PgCatalogInput input, CrawlContext ctx, CancellationToken ct) =>
        ValueTask.FromResult("internal-only-never-externally-callable");
}

[Collection(PostgresIntegrationCollection.Name)]
public sealed class OpenControlPlaneAcceptanceTests : IDisposable
{
    private static readonly JsonSerializerOptions WebJson = new(JsonSerializerDefaults.Web);

    private readonly PostgresContainerFixture _postgres;
    private readonly string _tempRoot;

    public OpenControlPlaneAcceptanceTests(PostgresContainerFixture postgres)
    {
        _postgres = postgres;
        _tempRoot = Path.Combine(Path.GetTempPath(), $"crawler-d09-int-{Guid.NewGuid():N}");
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
            // Best-effort cleanup of temp workspace.
        }
    }

    [Fact]
    public async Task D09_OutOfProcess_CrawlerHost_FullOpenControlPlane_RestSseGrpc_MultiTenant_Acceptance()
    {
        await using var workload = await WorkloadServerApp.StartAsync(new WorkloadServerOptions());
        var workloadUrl = workload.BaseAddress.ToString().TrimEnd('/');

        var workspaceDir = Path.Combine(_tempRoot, "d09-plugin-src");
        var packagesDir = Path.Combine(_tempRoot, "d09-packages");
        var storeDir = Path.Combine(_tempRoot, "d09-store");
        var dbPath = Path.Combine(_tempRoot, "d09-control-plane.db");
        Directory.CreateDirectory(workspaceDir);
        Directory.CreateDirectory(packagesDir);
        Directory.CreateDirectory(storeDir);

        // 0. Build & pack a real dynamically loaded .spider plugin calling live WorkloadServerApp!
        var (spiderId, archivePath) = await BuildD09PluginPackageAsync(workspaceDir, packagesDir);
        Assert.True(File.Exists(archivePath));

        // 1. Launch REAL out-of-process child `dotnet Crawler.Host.dll serve` with BOTH HTTP/1.1 REST/SSE and HTTP/2 (h2c) gRPC!
        await using var host = await OutOfProcessHostHandle.StartAsync(
            [
                "serve",
                "--role", "all",
                "--storage", "sqlite",
                "--connection", dbPath,
                "--urls", "http://127.0.0.1:0",
                "--grpc-urls", "http://127.0.0.1:0",
                "--store", storeDir,
                "--packages", packagesDir,
                "--auth-token", "tenantA:tok-tenant-a:tenant",
                "--auth-token", "tenantB:tok-tenant-b:tenant",
                "--auth-token", "ops:tok-operator:operator",
                "--allow-loopback-port", workload.Port.ToString(CultureInfo.InvariantCulture),
                "--inline-result-max-bytes", "2048",
                "--max-sync-wait-ms", "15000",
                "--worker-id", "d09-oop-worker-1",
            ]);

        Assert.NotNull(host.HttpUri);
        Assert.NotNull(host.GrpcUri);

        using var rawAnon = new HttpClient { BaseAddress = host.HttpUri, Timeout = TimeSpan.FromSeconds(30) };
        using var rawTenantA = CreateAuthHttpClient(host.HttpUri, "tok-tenant-a");
        using var rawTenantB = CreateAuthHttpClient(host.HttpUri, "tok-tenant-b");
        using var rawOps = CreateAuthHttpClient(host.HttpUri, "tok-operator");

        using var clientA = new CrawlerRemoteHttpClient(host.HttpUri, "tok-tenant-a", TimeSpan.FromSeconds(30));
        using var clientB = new CrawlerRemoteHttpClient(host.HttpUri, "tok-tenant-b", TimeSpan.FromSeconds(30));
        using var grpcA = new CrawlerRemoteGrpcClient(host.GrpcUri, "tok-tenant-a");
        using var grpcB = new CrawlerRemoteGrpcClient(host.GrpcUri, "tok-tenant-b");
        using var grpcAnon = new CrawlerRemoteGrpcClient(host.GrpcUri, bearerToken: null);

        // 2. Public Health, OpenAPI, Capabilities & Auth/Metrics guardrails.
        Assert.Equal(HttpStatusCode.OK, (await rawAnon.GetAsync("/health/live")).StatusCode);
        Assert.Equal(HttpStatusCode.OK, (await rawAnon.GetAsync("/health/ready")).StatusCode);

        var openApiResp = await rawAnon.GetAsync("/openapi/v1.json");
        Assert.Equal(HttpStatusCode.OK, openApiResp.StatusCode);
        var openApiJson = await openApiResp.Content.ReadAsStringAsync();
        using (var openApiDoc = JsonDocument.Parse(openApiJson))
        {
            Assert.True(openApiDoc.RootElement.TryGetProperty("paths", out var paths));
            Assert.True(paths.TryGetProperty("/v1/runs", out _));
            Assert.True(paths.TryGetProperty("/v1/capabilities", out _));
        }

        var caps = await clientA.GetCapabilitiesAsync();
        Assert.Equal("v1", caps.ApiVersion);
        Assert.Equal("all", caps.Role);
        Assert.Equal("sqlite", caps.StorageProvider);
        Assert.Equal(2048, caps.InlineResultMaxBytes);
        Assert.Contains("unified-runtime", caps.Features);
        Assert.Contains("grpc-control-v1", caps.Features);

        // Unauthenticated protected endpoint -> 401 RFC 9457 ProblemDetails!
        var unauthResp = await rawAnon.GetAsync("/v1/spiders");
        Assert.Equal(HttpStatusCode.Unauthorized, unauthResp.StatusCode);
        Assert.StartsWith("application/problem+json", unauthResp.Content.Headers.ContentType?.MediaType, StringComparison.OrdinalIgnoreCase);

        // Tenant token calling operator-only /metrics -> 403 Forbidden!
        Assert.Equal(HttpStatusCode.Forbidden, (await rawTenantA.GetAsync("/metrics")).StatusCode);

        // 3. Spider catalog & operations schema.
        var spiders = await clientA.ListSpidersAsync();
        var catalogSpider = Assert.Single(spiders, s => string.Equals(s.SpiderId, spiderId, StringComparison.Ordinal));
        Assert.Equal("1.0.0", catalogSpider.ActiveVersion);
        var opsSchema = await clientA.GetSpiderOperationsAsync(spiderId);
        Assert.Contains(opsSchema.Operations, static o => o.OperationId == "catalog.query");
        Assert.Contains(opsSchema.Operations, static o => o.OperationId == "catalog.slow");
        Assert.Contains(opsSchema.Operations, static o => o.OperationId == "catalog.large");
        Assert.Contains(opsSchema.Operations, static o => o.OperationId == "catalog.flaky");

        // 4. Ad-hoc /invoke fast path -> 200 OK + Location header + golden WorkloadGoldenData match!
        var expectedGolden1 = WorkloadGoldenData.GetCatalogItem(1);
        using (var rawInvoke = await PostJsonWithHeadersAsync(
            rawTenantA,
            $"/v1/spiders/{spiderId}/operations/catalog.query/invoke",
            new { input = new { baseUrl = workloadUrl, cursor = 0, pageSize = 3 }, businessKey = "bk-fast-1", waitTimeoutMs = 10_000 }))
        {
            Assert.Equal(HttpStatusCode.OK, rawInvoke.StatusCode);
            Assert.NotNull(rawInvoke.Headers.Location);
            Assert.StartsWith("/v1/invocations/", rawInvoke.Headers.Location!.ToString(), StringComparison.Ordinal);

            var fastJson = await rawInvoke.Content.ReadAsStringAsync();
            using var doc = JsonDocument.Parse(fastJson);
            var root = doc.RootElement;
            Assert.Equal("Succeeded", root.GetProperty("taskState").GetString());
            Assert.True(root.GetProperty("completed").GetBoolean());
            Assert.Equal(expectedGolden1.Sku, root.GetProperty("result").GetProperty("firstSku").GetString());
            Assert.Equal(expectedGolden1.Title, root.GetProperty("result").GetProperty("firstTitle").GetString());
            Assert.Equal(expectedGolden1.Price, root.GetProperty("result").GetProperty("firstPrice").GetDecimal());
        }

        // 5. Large inline result -> 200 OK + inlineTruncated=true + authorized resultRef fetchable by Tenant A & blocked 403 for Tenant B!
        var largeInv = await clientA.InvokeOperationAsync(
            spiderId,
            "catalog.large",
            new RemoteInvokeRequest(
                Input: new { sizeBytes = 4096, label = "big-payload" },
                BusinessKey: "bk-large-1",
                WaitTimeoutMs: 10_000));
        Assert.Equal(200, largeInv.StatusCode);
        Assert.True(largeInv.InlineTruncated);
        Assert.Null(largeInv.Result);
        Assert.NotNull(largeInv.ResultRef);
        Assert.True(largeInv.ResultRef!.PayloadBytes > 2048);

        var largeResultRespA = await rawTenantA.GetAsync(largeInv.ResultRef.Url);
        Assert.Equal(HttpStatusCode.OK, largeResultRespA.StatusCode);
        var largeResultText = await largeResultRespA.Content.ReadAsStringAsync();
        Assert.Contains("big-payload", largeResultText, StringComparison.Ordinal);
        Assert.Equal(HttpStatusCode.Forbidden, (await rawTenantB.GetAsync(largeInv.ResultRef.Url)).StatusCode);

        // 6. Short waitTimeoutMs -> 202 Accepted + poll GET /v1/invocations/{id} -> live authoritative Succeeded!
        var slowInv = await clientA.InvokeOperationAsync(
            spiderId,
            "catalog.slow",
            new RemoteInvokeRequest(
                Input: new { baseUrl = workloadUrl, delayMs = 450, tag = "slow-202" },
                BusinessKey: "bk-slow-202",
                WaitTimeoutMs: 40));
        Assert.Equal(202, slowInv.StatusCode);
        Assert.False(slowInv.Completed);
        Assert.NotNull(slowInv.PollUrl);

        var completedSlow = await PollUntilAsync(
            () => clientA.GetInvocationAsync(slowInv.InvocationId),
            static r => r.Completed,
            TimeSpan.FromSeconds(10));
        Assert.Equal("Succeeded", completedSlow.TaskState);
        Assert.Equal("slow-202", completedSlow.Result!.Value.GetProperty("tag").GetString());
        Assert.Equal(expectedGolden1.Sku, completedSlow.Result!.Value.GetProperty("firstSku").GetString());

        // 7. HTTP client disconnect mid-wait -> durable Run/Task STILL completes and is queryable!
        var disconnectKey = $"idem-disconnect-{Guid.NewGuid():N}";
        var disconnectReq = new RemoteInvokeRequest(
            Input: new { baseUrl = workloadUrl, delayMs = 500, tag = "survived-disconnect" },
            BusinessKey: "bk-disconnect",
            WaitTimeoutMs: 10_000,
            IdempotencyKey: disconnectKey);

        using (var abortCts = new CancellationTokenSource(TimeSpan.FromMilliseconds(120)))
        {
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
                clientA.InvokeOperationAsync(spiderId, "catalog.slow", disconnectReq, abortCts.Token).AsTask());
        }

        // Wait briefly for the disconnected task to finish durably on the Host worker, then replay Idempotency-Key!
        var replayedDisconnect = await clientA.InvokeOperationAsync(spiderId, "catalog.slow", disconnectReq);
        var durableDisconnect = await PollUntilAsync(
            () => clientA.GetInvocationAsync(replayedDisconnect.InvocationId),
            static r => r.Completed,
            TimeSpan.FromSeconds(10));
        Assert.Equal("Succeeded", durableDisconnect.TaskState);
        Assert.Equal("survived-disconnect", durableDisconnect.Result!.Value.GetProperty("tag").GetString());

        // 8. Idempotency-Key: same body -> exact replay with ZERO duplicate target HTTP call; different body -> 409 Conflict!
        var reqCountBeforeIdem = workload.Telemetry.TotalPhysicalRequests;
        var idemKey = $"idem-unique-{Guid.NewGuid():N}";
        var idemBody1 = new RemoteInvokeRequest(
            Input: new { baseUrl = workloadUrl, cursor = 2, pageSize = 2 },
            BusinessKey: "bk-idem-1",
            WaitTimeoutMs: 10_000,
            IdempotencyKey: idemKey);

        var idemFirst = await clientA.InvokeOperationAsync(spiderId, "catalog.query", idemBody1);
        var idemSecond = await clientA.InvokeOperationAsync(spiderId, "catalog.query", idemBody1);
        Assert.Equal(200, idemFirst.StatusCode);
        Assert.Equal(idemFirst.InvocationId, idemSecond.InvocationId);
        Assert.Equal(idemFirst.RunId, idemSecond.RunId);
        Assert.Equal(idemFirst.TaskId, idemSecond.TaskId);
        Assert.Equal(reqCountBeforeIdem + 1, workload.Telemetry.TotalPhysicalRequests);

        var idemConflictEx = await Assert.ThrowsAsync<CrawlerRemoteApiException>(() =>
            clientA.InvokeOperationAsync(
                spiderId,
                "catalog.query",
                new RemoteInvokeRequest(
                    Input: new { baseUrl = workloadUrl, cursor = 5, pageSize = 2 },
                    BusinessKey: "bk-idem-different",
                    WaitTimeoutMs: 10_000,
                    IdempotencyKey: idemKey)).AsTask());
        Assert.Equal(409, idemConflictEx.ResponseStatusCode);
        Assert.Equal("idempotency_conflict", idemConflictEx.ErrorCode);

        // 9. Batch POST /v1/runs + POST /v1/runs/{id}/tasks (batch + seal) + BusinessKey + keyset pagination + /progress + /results + /attempts!
        var batchRun = await clientA.CreateRunAsync(new RemoteCreateRunRequest(
            SpiderId: spiderId,
            SolutionId: "sol-d09-batch",
            IsContinuous: false,
            Seal: false,
            ProducerId: "batch-prod-1"));

        var batchTasks = new[]
        {
            new RemoteTaskInput(TaskKind: "Operation", OperationName: "catalog.query", Input: new { baseUrl = workloadUrl, cursor = 0, pageSize = 1 }, BusinessKey: "bk-grp-1", SourceId: "src-d09"),
            new RemoteTaskInput(TaskKind: "Operation", OperationName: "catalog.query", Input: new { baseUrl = workloadUrl, cursor = 1, pageSize = 1 }, BusinessKey: "bk-grp-1", SourceId: "src-d09"),
            new RemoteTaskInput(TaskKind: "Operation", OperationName: "catalog.query", Input: new { baseUrl = workloadUrl, cursor = 2, pageSize = 1 }, BusinessKey: "bk-grp-2", SourceId: "src-d09"),
            new RemoteTaskInput(TaskKind: "Operation", OperationName: "catalog.query", Input: new { baseUrl = workloadUrl, cursor = 3, pageSize = 1 }, BusinessKey: "bk-grp-2", SourceId: "src-d09"),
            new RemoteTaskInput(TaskKind: "Operation", OperationName: "catalog.query", Input: new { baseUrl = workloadUrl, cursor = 4, pageSize = 1 }, BusinessKey: "bk-grp-2", SourceId: "src-d09"),
        };
        var submitAck = await clientA.SubmitRunTasksAsync(batchRun.RunId, batchTasks, seal: true, producerId: "batch-prod-1");
        Assert.Equal(5, submitAck.AcceptedCount);
        Assert.True(submitAck.ProducerSealed);

        var finalBatchProg = await PollUntilAsync(
            () => clientA.GetRunProgressAsync(batchRun.RunId),
            static p => p.Succeeded == 5 && p.AllProducersSealed,
            TimeSpan.FromSeconds(15));
        Assert.Equal(5, finalBatchProg.Succeeded);
        Assert.Equal(0, finalBatchProg.Dead);

        // Keyset cursor pagination walking 5 tasks in pages of 2 (2 + 2 + 1).
        var walkedTaskIds = new List<string>();
        string? cursor = null;
        var pages = 0;
        while (true)
        {
            var page = await clientA.QueryRunTasksAsync(batchRun.RunId, cursor: cursor, limit: 2);
            pages++;
            walkedTaskIds.AddRange(page.Items.Select(static t => t.TaskId));
            if (!page.HasMore)
            {
                break;
            }

            cursor = page.NextCursor;
            Assert.NotNull(cursor);
        }

        Assert.Equal(3, pages);
        Assert.Equal(5, walkedTaskIds.Distinct(StringComparer.Ordinal).Count());

        var bkFiltered = await clientA.QueryRunTasksAsync(batchRun.RunId, businessKey: "bk-grp-1");
        Assert.Equal(2, bkFiltered.Items.Count);
        Assert.All(bkFiltered.Items, static t => Assert.Equal("bk-grp-1", t.BusinessKey));

        var batchResults = await clientA.QueryRunResultsAsync(batchRun.RunId, limit: 10);
        Assert.Equal(5, batchResults.Items.Count);

        var firstBatchAttempts = await clientA.GetTaskAttemptsAsync(walkedTaskIds[0]);
        Assert.Single(firstBatchAttempts);
        Assert.Equal("Succeeded", firstBatchAttempts[0].ResultingState);

        // 10. Pause -> verify paused -> Resume -> completes!
        var pauseRun = await clientA.CreateRunAsync(new RemoteCreateRunRequest(
            SpiderId: spiderId,
            IsContinuous: false,
            Seal: false,
            ProducerId: "pause-prod"));
        var pauseOp = await clientA.PauseRunAsync(pauseRun.RunId, mode: "GracefulDrain", expectedRevision: pauseRun.Revision);
        Assert.NotEmpty(pauseOp.OperationId);

        // Query GET /v1/operations/{id} for Tenant A (200) and Tenant B (403)!
        var opRespA = await rawTenantA.GetAsync($"/v1/operations/{pauseOp.OperationId}");
        Assert.Equal(HttpStatusCode.OK, opRespA.StatusCode);
        Assert.Equal(HttpStatusCode.Forbidden, (await rawTenantB.GetAsync($"/v1/operations/{pauseOp.OperationId}")).StatusCode);

        var pausedView = await clientA.GetRunAsync(pauseRun.RunId);
        Assert.Contains(pausedView.State, new[] { "Pausing", "Paused" });

        // Submit a task while paused — it stays Ready while paused!
        await clientA.SubmitRunTasksAsync(
            pauseRun.RunId,
            [new RemoteTaskInput(TaskKind: "Operation", OperationName: "catalog.query", Input: new { baseUrl = workloadUrl, cursor = 0, pageSize = 1 }, BusinessKey: "bk-pause-1")],
            seal: true,
            producerId: "pause-prod");
        await Task.Delay(250);
        var whilePausedProg = await clientA.GetRunProgressAsync(pauseRun.RunId);
        Assert.Equal(0, whilePausedProg.Succeeded);

        // Resume Run -> task immediately executes & finishes!
        var latestPaused = await clientA.GetRunAsync(pauseRun.RunId);
        var resumeOp = await clientA.ResumeRunAsync(pauseRun.RunId, expectedRevision: latestPaused.Revision);
        Assert.Equal("Completed", resumeOp.State);

        var resumedProg = await PollUntilAsync(
            () => clientA.GetRunProgressAsync(pauseRun.RunId),
            static p => p.Succeeded == 1,
            TimeSpan.FromSeconds(10));
        Assert.Equal(1, resumedProg.Succeeded);

        // 11. Failed task Replay on an active (unsealed) Run -> preserves immutable prior failed attempt history & succeeds on attempt 2!
        var replayRun = await clientA.CreateRunAsync(new RemoteCreateRunRequest(
            SpiderId: spiderId,
            IsContinuous: false,
            Seal: false,
            ProducerId: "replay-prod"));
        var flakySubmit = await clientA.SubmitRunTasksAsync(
            replayRun.RunId,
            [
                new RemoteTaskInput(
                    TaskKind: "Operation",
                    OperationName: "catalog.flaky",
                    Input: new { baseUrl = workloadUrl, failUpToAttempt = 1 },
                    BusinessKey: "bk-flaky-1",
                    MaxAttempts: 1),
            ],
            seal: false,
            producerId: "replay-prod");
        var flakyTaskId = flakySubmit.Items[0].TaskId!;

        var deadProg = await PollUntilAsync(
            () => clientA.GetRunProgressAsync(replayRun.RunId),
            static p => p.Dead == 1,
            TimeSpan.FromSeconds(10));
        Assert.Equal(1, deadProg.Dead);

        var attemptsBeforeReplay = await clientA.GetTaskAttemptsAsync(flakyTaskId);
        Assert.Single(attemptsBeforeReplay);
        Assert.Equal("Dead", attemptsBeforeReplay[0].ResultingState);

        var replayResp = await clientA.ReplayTaskAsync(flakyTaskId, additionalAttempts: 1, auditReason: "D09 operator replay");
        Assert.True(replayResp.Replayed);

        var replayedProg = await PollUntilAsync(
            () => clientA.GetRunProgressAsync(replayRun.RunId),
            static p => p.Succeeded == 1,
            TimeSpan.FromSeconds(10));
        Assert.Equal(1, replayedProg.Succeeded);

        var attemptsAfterReplay = await clientA.GetTaskAttemptsAsync(flakyTaskId);
        Assert.Equal(2, attemptsAfterReplay.Count);
        Assert.Equal("Dead", attemptsAfterReplay[0].ResultingState);
        Assert.Equal("Succeeded", attemptsAfterReplay[1].ResultingState);

        // Seal the replay Run now that the replayed task succeeded.
        await clientA.SubmitRunTasksAsync(replayRun.RunId, tasks: [], seal: true, producerId: "replay-prod");

        // 12. SSE GET /v1/runs/{id}/events -> snapshot + delta -> disconnect -> emit new work -> reconnect Last-Event-ID -> zero missed events!
        var sseRun = await clientA.CreateRunAsync(new RemoteCreateRunRequest(
            SpiderId: spiderId,
            IsContinuous: false,
            Seal: false,
            ProducerId: "sse-prod"));
        await clientA.SubmitRunTasksAsync(
            sseRun.RunId,
            [new RemoteTaskInput(TaskKind: "Operation", OperationName: "catalog.query", Input: new { baseUrl = workloadUrl, cursor = 0, pageSize = 1 }, BusinessKey: "bk-sse-1")],
            seal: false,
            producerId: "sse-prod");

        var firstBatchSseEvents = new List<RemoteRunEvent>();
        using (var sseCts1 = new CancellationTokenSource(TimeSpan.FromSeconds(10)))
        {
            await foreach (var ev in clientA.WatchRunEventsSseAsync(sseRun.RunId, lastEventId: null, sseCts1.Token))
            {
                firstBatchSseEvents.Add(ev);
                if (ev.EventType == "task.succeeded")
                {
                    break;
                }
            }
        }

        Assert.Contains(firstBatchSseEvents, static e => e.IsSnapshot);
        var lastSeqBeforeDisconnect = firstBatchSseEvents.Where(static e => !e.IsSnapshot).Max(static e => e.EventSeq);
        Assert.True(lastSeqBeforeDisconnect > 0);

        // While SSE client is disconnected, submit & complete task #2 and seal!
        await clientA.SubmitRunTasksAsync(
            sseRun.RunId,
            [new RemoteTaskInput(TaskKind: "Operation", OperationName: "catalog.query", Input: new { baseUrl = workloadUrl, cursor = 1, pageSize = 1 }, BusinessKey: "bk-sse-2")],
            seal: true,
            producerId: "sse-prod");
        await PollUntilAsync(() => clientA.GetRunProgressAsync(sseRun.RunId), static p => p.Succeeded == 2, TimeSpan.FromSeconds(10));

        // Reconnect SSE strictly with Last-Event-ID -> MUST deliver strictly newer delta events with zero missed events!
        var resumedSseEvents = new List<RemoteRunEvent>();
        using (var sseCts2 = new CancellationTokenSource(TimeSpan.FromSeconds(10)))
        {
            await foreach (var ev in clientA.WatchRunEventsSseAsync(sseRun.RunId, lastEventId: lastSeqBeforeDisconnect, sseCts2.Token))
            {
                resumedSseEvents.Add(ev);
                if (!ev.IsSnapshot && ev.EventType == "task.succeeded")
                {
                    break;
                }
            }
        }

        var resumedDeltas = resumedSseEvents.Where(static e => !e.IsSnapshot && !e.ResyncRequired).ToList();
        Assert.NotEmpty(resumedDeltas);
        Assert.All(resumedDeltas, e => Assert.True(e.EventSeq > lastSeqBeforeDisconnect));
        Assert.Contains(resumedDeltas, static e => e.EventType == "task.succeeded");

        // 13. Resource Policies GET/PATCH /v1/resource-policies/{scope}/{id} (operator).
        using (var patchPolicy = await SendJsonAsync(
            rawOps,
            HttpMethod.Patch,
            "/v1/resource-policies/source/src-d09",
            new { resourceKind = "RequestConcurrency", limit = 4, burstCapacity = 10, windowSeconds = 1 }))
        {
            Assert.Equal(HttpStatusCode.OK, patchPolicy.StatusCode);
        }

        using (var getPolicy = await rawOps.GetAsync("/v1/resource-policies/source/src-d09"))
        {
            Assert.Equal(HttpStatusCode.OK, getPolicy.StatusCode);
            var policyText = await getPolicy.Content.ReadAsStringAsync();
            using var doc = JsonDocument.Parse(policyText);
            var policies = doc.RootElement.GetProperty("policies").EnumerateArray().ToList();
            var conc = Assert.Single(policies, static p => p.GetProperty("resourceKind").GetString() == "RequestConcurrency");
            Assert.Equal(4, conc.GetProperty("limit").GetInt64());
        }

        // 14. Schedule Plans POST/GET/PATCH /v1/plans (and cross-tenant 403!).
        string planId;
        using (var createPlan = await PostJsonWithHeadersAsync(
            rawTenantA,
            "/v1/plans",
            new
            {
                spiderId,
                cronExpression = "*/5 * * * *",
                timeZoneId = "UTC",
                misfirePolicy = "Skip",
                overlapPolicy = "Forbid",
                enabled = true,
            }))
        {
            Assert.Equal(HttpStatusCode.Created, createPlan.StatusCode);
            using var doc = JsonDocument.Parse(await createPlan.Content.ReadAsStringAsync());
            planId = doc.RootElement.GetProperty("planId").GetString()!;
        }

        Assert.Equal(HttpStatusCode.OK, (await rawTenantA.GetAsync($"/v1/plans/{planId}")).StatusCode);
        Assert.Equal(HttpStatusCode.Forbidden, (await rawTenantB.GetAsync($"/v1/plans/{planId}")).StatusCode);

        using (var patchPlan = await SendJsonAsync(rawTenantA, HttpMethod.Patch, $"/v1/plans/{planId}", new { enabled = false }))
        {
            Assert.Equal(HttpStatusCode.OK, patchPlan.StatusCode);
            using var doc = JsonDocument.Parse(await patchPlan.Content.ReadAsStringAsync());
            Assert.False(doc.RootElement.GetProperty("enabled").GetBoolean());
        }

        // 15. Subscriptions SSRF rejection on AWS/Cloud metadata IP + valid creation & /deliveries + cross-tenant 403!
        using (var ssrfSub = await PostJsonWithHeadersAsync(
            rawTenantA,
            "/v1/subscriptions",
            new
            {
                targetKind = "Webhook",
                targetAddress = "http://169.254.169.254/latest/meta-data/",
                eventTypes = new[] { "run.completed" },
            }))
        {
            Assert.Equal(HttpStatusCode.BadRequest, ssrfSub.StatusCode);
        }

        string subscriptionId;
        using (var validSub = await PostJsonWithHeadersAsync(
            rawTenantA,
            "/v1/subscriptions",
            new
            {
                targetKind = "Kafka",
                targetAddress = "crawler-events-tenant-a",
                eventTypes = new[] { "run.completed", "task.succeeded" },
                enabled = true,
            }))
        {
            Assert.Equal(HttpStatusCode.Created, validSub.StatusCode);
            using var doc = JsonDocument.Parse(await validSub.Content.ReadAsStringAsync());
            subscriptionId = doc.RootElement.GetProperty("subscriptionId").GetString()!;
        }

        Assert.Equal(HttpStatusCode.OK, (await rawTenantA.GetAsync($"/v1/subscriptions/{subscriptionId}/deliveries")).StatusCode);
        Assert.Equal(HttpStatusCode.Forbidden, (await rawTenantB.GetAsync($"/v1/subscriptions/{subscriptionId}/deliveries")).StatusCode);

        // 16. Workers & Partitions (operator endpoints).
        using (var workersResp = await rawOps.GetAsync("/v1/workers"))
        {
            Assert.Equal(HttpStatusCode.OK, workersResp.StatusCode);
            var workersBody = await workersResp.Content.ReadAsStringAsync();
            Assert.Contains("d09-oop-worker-1", workersBody, StringComparison.Ordinal);
        }

        Assert.Equal(HttpStatusCode.OK, (await rawOps.GetAsync("/v1/partitions")).StatusCode);
        Assert.Equal(HttpStatusCode.Forbidden, (await rawTenantA.GetAsync("/v1/workers")).StatusCode);

        // 17. Strict Multi-Tenant Isolation across ALL resources (Tenant B MUST receive 403 Forbidden!).
        await AssertApiStatusAsync(403, () => clientB.GetRunAsync(batchRun.RunId).AsTask());
        await AssertApiStatusAsync(403, () => clientB.GetRunProgressAsync(batchRun.RunId).AsTask());
        await AssertApiStatusAsync(403, () => clientB.QueryRunTasksAsync(batchRun.RunId).AsTask());
        await AssertApiStatusAsync(403, () => clientB.QueryRunResultsAsync(batchRun.RunId).AsTask());
        await AssertApiStatusAsync(403, () => clientB.GetInvocationAsync(slowInv.InvocationId).AsTask());
        await AssertApiStatusAsync(403, () => clientB.GetTaskAttemptsAsync(walkedTaskIds[0]).AsTask());
        await AssertApiStatusAsync(403, () => clientB.ReplayTaskAsync(flakyTaskId).AsTask());
        await AssertApiStatusAsync(403, () => clientB.PauseRunAsync(batchRun.RunId).AsTask());
        Assert.Equal(HttpStatusCode.Forbidden, (await rawTenantB.GetAsync($"/v1/runs/{batchRun.RunId}/events")).StatusCode);

        // 18. Native Prometheus /metrics check (AFTER real requests & tasks -> verify low-cardinality exposition!).
        using (var metricsResp = await rawOps.GetAsync("/metrics"))
        {
            Assert.Equal(HttpStatusCode.OK, metricsResp.StatusCode);
            var metricsText = await metricsResp.Content.ReadAsStringAsync();
            Assert.Contains("# TYPE ", metricsText, StringComparison.Ordinal);
            Assert.DoesNotContain("task_id=", metricsText, StringComparison.OrdinalIgnoreCase);
            Assert.DoesNotContain("run_id=", metricsText, StringComparison.OrdinalIgnoreCase);
            Assert.DoesNotContain("url=", metricsText, StringComparison.OrdinalIgnoreCase);
            Assert.DoesNotContain("tenant_id=", metricsText, StringComparison.OrdinalIgnoreCase);
            Assert.DoesNotContain("business_key=", metricsText, StringComparison.OrdinalIgnoreCase);
            Assert.DoesNotContain("bk-fast-1", metricsText, StringComparison.Ordinal);
        }

        // 19. Out-of-process gRPC over HTTP/2 (h2c) via CrawlerRemoteGrpcClient!
        var grpcCaps = await grpcA.GetCapabilitiesAsync();
        Assert.Equal("v1", grpcCaps.ApiVersion);
        Assert.Equal("sqlite", grpcCaps.StorageProvider);

        var grpcSpiders = await grpcA.ListSpidersAsync();
        Assert.Contains(grpcSpiders, s => s.SpiderId == spiderId);

        var grpcInvoke = await grpcA.InvokeOperationAsync(
            spiderId,
            "catalog.query",
            new RemoteInvokeRequest(
                Input: new { baseUrl = workloadUrl, cursor = 0, pageSize = 2 },
                BusinessKey: "bk-grpc-1",
                WaitTimeoutMs: 10_000));
        Assert.Equal(200, grpcInvoke.StatusCode);
        Assert.Equal("Succeeded", grpcInvoke.TaskState);
        Assert.Equal(expectedGolden1.Sku, grpcInvoke.Result!.Value.GetProperty("firstSku").GetString());

        var grpcGetInv = await grpcA.GetInvocationAsync(grpcInvoke.InvocationId);
        Assert.Equal(grpcInvoke.InvocationId, grpcGetInv.InvocationId);
        Assert.Equal("Succeeded", grpcGetInv.TaskState);

        var grpcRun = await grpcA.CreateRunAsync(new RemoteCreateRunRequest(
            SpiderId: spiderId,
            Seal: false,
            ProducerId: "grpc-prod"));
        var grpcSubmit = await grpcA.SubmitTasksAsync(
            grpcRun.RunId,
            [new RemoteTaskInput(TaskKind: "Operation", OperationName: "catalog.query", Input: new { baseUrl = workloadUrl, cursor = 1, pageSize = 1 }, BusinessKey: "bk-grpc-run")],
            seal: true,
            producerId: "grpc-prod");
        Assert.Equal(1, grpcSubmit.AcceptedCount);

        var grpcStreamEvents = new List<RemoteRunEvent>();
        using (var grpcStreamCts = new CancellationTokenSource(TimeSpan.FromSeconds(10)))
        {
            await foreach (var ev in grpcA.WatchRunEventsAsync(grpcRun.RunId, afterEventSeq: 0, stopWhenTerminal: true, grpcStreamCts.Token))
            {
                grpcStreamEvents.Add(ev);
                if (ev.EventType is "task.succeeded" or "run.completed")
                {
                    break;
                }
            }
        }

        Assert.NotEmpty(grpcStreamEvents);

        // gRPC Auth enforcement: unauthenticated -> Unauthenticated; cross-tenant -> PermissionDenied!
        var unauthGrpcEx = await Assert.ThrowsAsync<RpcException>(() => grpcAnon.ListSpidersAsync().AsTask());
        Assert.Equal(StatusCode.Unauthenticated, unauthGrpcEx.StatusCode);

        var crossTenantGrpcEx = await Assert.ThrowsAsync<RpcException>(() => grpcB.GetInvocationAsync(grpcInvoke.InvocationId).AsTask());
        Assert.Equal(StatusCode.PermissionDenied, crossTenantGrpcEx.StatusCode);

        // 20. CLI `migrate` command on a fresh SQLite DB (V001-V005 applied, second run 0 applied).
        var freshMigrateDb = Path.Combine(_tempRoot, "cli-migrate-check.db");
        using (var sw1 = new StringWriter())
        using (var err1 = new StringWriter())
        {
            var code1 = await CrawlerCliApplication.RunAsync(["migrate", "--storage", "sqlite", "--connection", freshMigrateDb], sw1, err1);
            Assert.Equal(CliJsonOutput.ExitSuccess, code1);
            using var doc = JsonDocument.Parse(sw1.ToString());
            Assert.True(doc.RootElement.GetProperty("ok").GetBoolean());
            Assert.Equal(5, doc.RootElement.GetProperty("appliedCount").GetInt32());
        }

        using (var sw2 = new StringWriter())
        using (var err2 = new StringWriter())
        {
            var code2 = await CrawlerCliApplication.RunAsync(["migrate", "--storage", "sqlite", "--connection", freshMigrateDb], sw2, err2);
            Assert.Equal(CliJsonOutput.ExitSuccess, code2);
            using var doc = JsonDocument.Parse(sw2.ToString());
            Assert.Equal(0, doc.RootElement.GetProperty("appliedCount").GetInt32());
        }
    }

    [Fact]
    public async Task D09_PostgreSql16_RealControlPlane_EndToEnd_InvokeIdempotencyPauseReplaySseResyncAndGrpc()
    {
        await using var workload = await WorkloadServerApp.StartAsync(new WorkloadServerOptions());
        var workloadUrl = workload.BaseAddress.ToString().TrimEnd('/');

        // Verify V001–V003 PostgreSQL migrations apply cleanly and idempotently against real PG 16!
        var pgMigrator = new PostgresMigrationRunner(new PostgresPersistenceOptions { ConnectionString = _postgres.ConnectionString });
        _ = await pgMigrator.MigrateAsync();
        var secondPass = await pgMigrator.MigrateAsync();
        Assert.Empty(secondPass);

        var storeDir = Path.Combine(_tempRoot, "pg-host-store");
        Directory.CreateDirectory(storeDir);

        await using var app = CrawlerCliApplication.BuildServeWebApplication(
            new CrawlerCliApplication.ServeHostOptions
            {
                Role = "all",
                Storage = "postgres",
                ConnectionString = _postgres.ConnectionString,
                Urls = "http://127.0.0.1:0",
                GrpcUrls = "http://127.0.0.1:0",
                StorePath = storeDir,
                EnableAuthentication = true,
                AuthTokens =
                [
                    new ConfiguredTenantToken("pg-tok-a", "pg-tenant-a", "pg-user-a", IsOperator: false),
                    new ConfiguredTenantToken("pg-tok-b", "pg-tenant-b", "pg-user-b", IsOperator: false),
                    new ConfiguredTenantToken("pg-tok-ops", "pg-ops", "pg-admin", IsOperator: true),
                ],
                AllowedLoopbackTargetPorts = [workload.Port],
                WorkerId = $"pg-worker-{Guid.NewGuid():N}"[..24],
            });

        // Register in-process compiled Spiders via source-generated registry on the composition root.
        var registry = app.Services.GetRequiredService<SpiderRegistrationRegistry>();
        Crawler.Generated.Crawler_Tests_Integration.GeneratedSpiderRegistry.Instance.Register(registry);

        await app.StartAsync();
        try
        {
            var addresses = app.Services.GetRequiredService<IServer>().Features.Get<IServerAddressesFeature>()!.Addresses.ToArray();
            Assert.Equal(2, addresses.Length);
            var httpUri = new Uri(addresses[0]);
            var grpcUri = new Uri(addresses[1]);

            using var clientA = new CrawlerRemoteHttpClient(httpUri, "pg-tok-a", TimeSpan.FromSeconds(30));
            using var clientB = new CrawlerRemoteHttpClient(httpUri, "pg-tok-b", TimeSpan.FromSeconds(30));
            using var grpcA = new CrawlerRemoteGrpcClient(grpcUri, "pg-tok-a");

            var caps = await clientA.GetCapabilitiesAsync();
            Assert.Equal("postgres", caps.StorageProvider);

            // 1. /invoke + Idempotency-Key replay & 409 conflict on real PostgreSQL 16!
            var expected1 = WorkloadGoldenData.GetCatalogItem(1);
            var pgIdemKey = $"pg-idem-{Guid.NewGuid():N}";
            var req1 = new RemoteInvokeRequest(
                Input: new { baseUrl = workloadUrl, cursor = 0, pageSize = 2 },
                BusinessKey: "pg-bk-1",
                WaitTimeoutMs: 10_000,
                IdempotencyKey: pgIdemKey);

            var inv1 = await clientA.InvokeOperationAsync("d09.pgcatalog", "catalog.query", req1);
            var inv1Replay = await clientA.InvokeOperationAsync("d09.pgcatalog", "catalog.query", req1);
            Assert.Equal(200, inv1.StatusCode);
            Assert.Equal("Succeeded", inv1.TaskState);
            Assert.Equal(expected1.Sku, inv1.Result!.Value.GetProperty("firstSku").GetString());
            Assert.Equal(inv1.InvocationId, inv1Replay.InvocationId);

            var conflictEx = await Assert.ThrowsAsync<CrawlerRemoteApiException>(() =>
                clientA.InvokeOperationAsync(
                    "d09.pgcatalog",
                    "catalog.query",
                    new RemoteInvokeRequest(
                        Input: new { baseUrl = workloadUrl, cursor = 4, pageSize = 2 },
                        WaitTimeoutMs: 10_000,
                        IdempotencyKey: pgIdemKey)).AsTask());
            Assert.Equal(409, conflictEx.ResponseStatusCode);

            // 2. Strict multi-tenant isolation on PostgreSQL 16!
            await AssertApiStatusAsync(403, () => clientB.GetInvocationAsync(inv1.InvocationId).AsTask());
            await AssertApiStatusAsync(403, () => clientB.GetRunAsync(inv1.RunId).AsTask());

            // 3. Failure -> Replay preserving attempt history on PostgreSQL 16 (active unsealed Run)!
            var pgReplayRun = await clientA.CreateRunAsync(new RemoteCreateRunRequest(
                SpiderId: "d09.pgcatalog",
                IsContinuous: false,
                Seal: false,
                ProducerId: "pg-replay-prod"));
            var pgFlakySubmit = await clientA.SubmitRunTasksAsync(
                pgReplayRun.RunId,
                [
                    new RemoteTaskInput(
                        TaskKind: "Operation",
                        OperationName: "catalog.query",
                        Input: new { baseUrl = workloadUrl, failUpToAttempt = 1 },
                        BusinessKey: "pg-flaky-1",
                        MaxAttempts: 1),
                ],
                seal: false,
                producerId: "pg-replay-prod");
            var pgFlakyTaskId = pgFlakySubmit.Items[0].TaskId!;

            var pgDeadProg = await PollUntilAsync(
                () => clientA.GetRunProgressAsync(pgReplayRun.RunId),
                static p => p.Dead == 1,
                TimeSpan.FromSeconds(10));
            Assert.Equal(1, pgDeadProg.Dead);

            var replay = await clientA.ReplayTaskAsync(pgFlakyTaskId, additionalAttempts: 1, auditReason: "pg-replay");
            Assert.True(replay.Replayed);

            var pgReplayedProg = await PollUntilAsync(
                () => clientA.GetRunProgressAsync(pgReplayRun.RunId),
                static p => p.Succeeded == 1,
                TimeSpan.FromSeconds(10));
            Assert.Equal(1, pgReplayedProg.Succeeded);

            var pgAttempts = await clientA.GetTaskAttemptsAsync(pgFlakyTaskId);
            Assert.Equal(2, pgAttempts.Count);
            Assert.Equal("Dead", pgAttempts[0].ResultingState);
            Assert.Equal("Succeeded", pgAttempts[1].ResultingState);

            await clientA.SubmitRunTasksAsync(pgReplayRun.RunId, tasks: [], seal: true, producerId: "pg-replay-prod");

            // 4. SSE retention-horizon resync_required on real PostgreSQL 16!
            var cpStore = app.Services.GetRequiredService<IControlPlaneStore>();
            var pgRunId = new RunId(pgReplayRun.RunId);
            var evPageBeforePrune = await cpStore.QueryRunEventsAsync(pgRunId, afterEventSeq: 0, limit: 100);
            Assert.True(evPageBeforePrune.Events.Count >= 2);
            var oldestSeq = evPageBeforePrune.Events[0].EventSeq;
            var latestSeq = evPageBeforePrune.Events[^1].EventSeq;

            var prunedCount = await cpStore.PruneRunEventsBeforeAsync(pgRunId, keepFromEventSeq: latestSeq);
            Assert.True(prunedCount >= 1);

            var receivedEvents = new List<RemoteRunEvent>();
            using (var sseCts = new CancellationTokenSource(TimeSpan.FromSeconds(5)))
            {
                await foreach (var ev in clientA.WatchRunEventsSseAsync(pgReplayRun.RunId, lastEventId: oldestSeq, sseCts.Token))
                {
                    receivedEvents.Add(ev);
                    if (ev.ResyncRequired)
                    {
                        break;
                    }
                }
            }

            Assert.Contains(receivedEvents, static e => e.ResyncRequired);

            // 5. gRPC over HTTP/2 against PostgreSQL-backed Host!
            var grpcResp = await grpcA.InvokeOperationAsync(
                "d09.pgcatalog",
                "catalog.query",
                new RemoteInvokeRequest(
                    Input: new { baseUrl = workloadUrl, cursor = 1, pageSize = 1 },
                    WaitTimeoutMs: 10_000));
            Assert.Equal(200, grpcResp.StatusCode);
            Assert.Equal("Succeeded", grpcResp.TaskState);

            // 6. WP09-R2-01 / WP09-R2-04: Real PostgreSQL 16 atomic FOR UPDATE SKIP LOCKED webhook claiming —
            //    50 Kafka/disabled-webhook deliveries NEVER starve enabled webhooks, and concurrent coordinators claim disjoint rows!
            //    Use a deterministic synthetic clock (+1h) so the live HostMaintenanceAndWebhookService polling at UtcNow does not race with our direct store test.
            var pgHookTenant = new TenantId($"pg-hook-{Guid.NewGuid():N}"[..20]);
            var pgNow = DateTimeOffset.UtcNow.AddHours(1);
            var pgKafkaSub = $"pg-sub-kafka-{Guid.NewGuid():N}"[..24];
            var pgOffSub = $"pg-sub-off-{Guid.NewGuid():N}"[..24];
            var pgOnSub = $"pg-sub-on-{Guid.NewGuid():N}"[..24];
            await cpStore.CreateSubscriptionAsync(new SubscriptionRecord(pgKafkaSub, pgHookTenant, SubscriptionTargetKind.Kafka, "topic-pg", ["*"], null, Enabled: true, pgNow));
            await cpStore.CreateSubscriptionAsync(new SubscriptionRecord(pgOffSub, pgHookTenant, SubscriptionTargetKind.Webhook, "https://off.example/pg", ["*"], null, Enabled: false, pgNow));
            await cpStore.CreateSubscriptionAsync(new SubscriptionRecord(pgOnSub, pgHookTenant, SubscriptionTargetKind.Webhook, "https://on.example/pg", ["*"], null, Enabled: true, pgNow));

            for (var i = 0; i < 25; i++)
            {
                await cpStore.RecordDeliveryAsync(new SubscriptionDeliveryRecord($"pg-k-{Guid.NewGuid():N}"[..28], pgKafkaSub, pgHookTenant, i + 1, 0, SubscriptionDeliveryStatus.Pending, null, null, pgNow.AddSeconds(-120 + i), null, "task.succeeded", "{}", pgNow.AddSeconds(-120 + i)));
                await cpStore.RecordDeliveryAsync(new SubscriptionDeliveryRecord($"pg-o-{Guid.NewGuid():N}"[..28], pgOffSub, pgHookTenant, i + 1, 0, SubscriptionDeliveryStatus.Pending, null, null, pgNow.AddSeconds(-90 + i), null, "task.succeeded", "{}", pgNow.AddSeconds(-90 + i)));
            }

            for (var i = 0; i < 4; i++)
            {
                await cpStore.RecordDeliveryAsync(new SubscriptionDeliveryRecord($"pg-w-{Guid.NewGuid():N}"[..28], pgOnSub, pgHookTenant, 500 + i, 0, SubscriptionDeliveryStatus.Pending, null, null, pgNow.AddSeconds(-10 + i), null, "task.succeeded", "{}", pgNow.AddSeconds(-10 + i)));
            }

            var pgConcurrentClaims = await Task.WhenAll(
                cpStore.ClaimDueWebhookDeliveriesAsync(pgNow, TimeSpan.FromSeconds(30), limit: 2).AsTask(),
                cpStore.ClaimDueWebhookDeliveriesAsync(pgNow, TimeSpan.FromSeconds(30), limit: 2).AsTask());
            var pgClaimedAll = pgConcurrentClaims[0].Concat(pgConcurrentClaims[1]).ToArray();
            var pgClaimedForTest = pgClaimedAll.Where(d => d.SubscriptionId == pgOnSub).ToArray();
            Assert.Equal(4, pgClaimedForTest.Length);
            Assert.Equal(4, pgClaimedForTest.Select(static d => d.DeliveryId).Distinct(StringComparer.Ordinal).Count());
            Assert.DoesNotContain(pgClaimedAll, d => d.SubscriptionId == pgKafkaSub || d.SubscriptionId == pgOffSub);

            var pgThirdClaim = await cpStore.ClaimDueWebhookDeliveriesAsync(pgNow, TimeSpan.FromSeconds(30), limit: 32);
            Assert.DoesNotContain(pgThirdClaim, d => d.SubscriptionId == pgOnSub);
        }
        finally
        {
            await app.StopAsync();
        }
    }

    [Fact]
    public async Task D09_HostRoles_ApiOnlyDoesNotClaimTasks_WorkerRoleExecutesFromSharedDurableStore()
    {
        await using var workload = await WorkloadServerApp.StartAsync(new WorkloadServerOptions());
        var workloadUrl = workload.BaseAddress.ToString().TrimEnd('/');

        var sharedDbPath = Path.Combine(_tempRoot, "role-split-shared.db");
        var apiStore = Path.Combine(_tempRoot, "role-api-store");
        var workerStore = Path.Combine(_tempRoot, "role-worker-store");
        Directory.CreateDirectory(apiStore);
        Directory.CreateDirectory(workerStore);

        // Start Host 1 in `--role api` (MUST NOT claim or execute tasks!).
        await using var apiHost = CrawlerCliApplication.BuildServeWebApplication(new CrawlerCliApplication.ServeHostOptions
        {
            Role = "api",
            Storage = "sqlite",
            ConnectionString = sharedDbPath,
            Urls = "http://127.0.0.1:0",
            StorePath = apiStore,
            EnableAuthentication = false,
            AllowedLoopbackTargetPorts = [workload.Port],
            WorkerId = "role-api-node",
        });
        Crawler.Generated.Crawler_Tests_Integration.GeneratedSpiderRegistry.Instance.Register(
            apiHost.Services.GetRequiredService<SpiderRegistrationRegistry>());

        await apiHost.StartAsync();
        try
        {
            var apiUrl = new Uri(apiHost.Services.GetRequiredService<IServer>().Features.Get<IServerAddressesFeature>()!.Addresses.Single());
            using var client = new CrawlerRemoteHttpClient(apiUrl, timeout: TimeSpan.FromSeconds(15));

            var caps = await client.GetCapabilitiesAsync();
            Assert.Equal("api", caps.Role);

            // Submit a Run + Task via API-only host.
            var run = await client.CreateRunAsync(new RemoteCreateRunRequest(
                SpiderId: "d09.pgcatalog",
                Seal: true,
                ProducerId: "role-test",
                InitialTasks:
                [
                    new RemoteTaskInput(
                        TaskKind: "Operation",
                        OperationName: "catalog.query",
                        Input: new { baseUrl = workloadUrl, cursor = 0, pageSize = 1 },
                        BusinessKey: "bk-role-split"),
                ]));

            // Wait 450ms -> API-only host MUST NOT claim/execute the task!
            await Task.Delay(450);
            var progWhileApiOnly = await client.GetRunProgressAsync(run.RunId);
            Assert.Equal(1, progWhileApiOnly.Ready);
            Assert.Equal(0, progWhileApiOnly.Succeeded);
            Assert.Equal(0, workload.Telemetry.TotalPhysicalRequests);

            // Now start Host 2 in `--role worker` pointing to the EXACT SAME durable SQLite DB!
            await using var workerHost = CrawlerCliApplication.BuildServeWebApplication(new CrawlerCliApplication.ServeHostOptions
            {
                Role = "worker",
                Storage = "sqlite",
                ConnectionString = sharedDbPath,
                Urls = "http://127.0.0.1:0",
                StorePath = workerStore,
                EnableAuthentication = false,
                AllowedLoopbackTargetPorts = [workload.Port],
                WorkerId = "role-worker-node",
            });
            Crawler.Generated.Crawler_Tests_Integration.GeneratedSpiderRegistry.Instance.Register(
                workerHost.Services.GetRequiredService<SpiderRegistrationRegistry>());

            await workerHost.StartAsync();
            try
            {
                var progAfterWorker = await PollUntilAsync(
                    () => client.GetRunProgressAsync(run.RunId),
                    static p => p.Succeeded == 1,
                    TimeSpan.FromSeconds(10));
                Assert.Equal(1, progAfterWorker.Succeeded);
                Assert.Equal(1, workload.Telemetry.TotalPhysicalRequests);

                // WP09-08: Split-role `--role api` /invoke MUST return 200 OK rapidly (<3s) when remote `--role worker`
                // completes the task instead of stalling for full WaitTimeoutMs (10s), AND EventHub retains 0 entries!
                var splitSw = Stopwatch.StartNew();
                var splitInvoke = await client.InvokeOperationAsync(
                    "d09.pgcatalog",
                    "catalog.query",
                    new RemoteInvokeRequest(
                        Input: new { baseUrl = workloadUrl, cursor = 1, pageSize = 1 },
                        BusinessKey: "bk-split-fast-invoke",
                        WaitTimeoutMs: 10_000));
                splitSw.Stop();

                Assert.Equal(200, splitInvoke.StatusCode);
                Assert.Equal("Succeeded", splitInvoke.TaskState);
                Assert.True(
                    splitSw.Elapsed < TimeSpan.FromSeconds(3),
                    $"Split-role /invoke took {splitSw.Elapsed.TotalMilliseconds:F0}ms; expected fast DB-recheck wakeup (<3000ms).");

                var apiEventHub = apiHost.Services.GetRequiredService<ControlPlaneEventHub>();
                Assert.Equal(0, apiEventHub.ActiveTaskWaiterCount);
                Assert.Equal(0, apiEventHub.ActiveRunSignalCount);
            }
            finally
            {
                await workerHost.StopAsync();
            }
        }
        finally
        {
            await apiHost.StopAsync();
        }
    }

    [Fact]
    public async Task WP09_AdversarialSecurityAndIsolation_AuthBypass_PlanHijack_PathTraversal_ZipSlip_QuotaEscalation_AndScopes()
    {
        // End-to-end adversarial security regression suite covering WP09-01, WP09-02, WP09-03, WP09-04, WP09-10, WP09-14!
        await using var workload = await WorkloadServerApp.StartAsync(new WorkloadServerOptions());
        var workloadUrl = workload.BaseAddress.ToString().TrimEnd('/');

        var storeDir = Path.Combine(_tempRoot, "sec-store");
        var allowedDir = Path.Combine(_tempRoot, "allowed-pkgs");
        var forbiddenDir = Path.Combine(_tempRoot, "forbidden-host-secrets");
        Directory.CreateDirectory(storeDir);
        Directory.CreateDirectory(allowedDir);
        Directory.CreateDirectory(forbiddenDir);
        var secretHostFile = Path.Combine(forbiddenDir, "host-secret.txt");
        await File.WriteAllTextAsync(secretHostFile, "DO_NOT_EXFILTRATE");

        // WP09-14: Strict --auth-token parser accepts colons in secrets & explicit scopes, rejects malformed tokens!
        var parsedTokens = CrawlerCliApplication.ParseConfiguredTokens(
            [
                "tenant-a:sec:with:colons:tenant",
                "tenant=tenant-b;token=tok-b-secret;role=tenant;scopes=*",
                "tenant=tenant-a;token=tok-a-readonly;role=tenant;scopes=runs:read,spiders:read",
                "ops:ops:super:secret:operator",
            ],
            envTokens: null);
        Assert.Equal(4, parsedTokens.Count);
        Assert.Equal("sec:with:colons", parsedTokens[0].Token);
        Assert.False(parsedTokens[0].IsOperator);
        Assert.Equal(["runs:read", "spiders:read"], parsedTokens[2].Scopes);
        Assert.Equal("ops:super:secret", parsedTokens[3].Token);
        Assert.True(parsedTokens[3].IsOperator);

        Assert.Throws<ArgumentException>(() => CrawlerCliApplication.ParseConfiguredTokens(["malformed-no-colon"], null));
        Assert.Throws<ArgumentException>(() => CrawlerCliApplication.ParseConfiguredTokens([":missing-tenant"], null));
        Assert.Throws<ArgumentException>(() => CrawlerCliApplication.ParseConfiguredTokens(["tenant-a:"], null));
        Assert.Throws<ArgumentException>(() => CrawlerCliApplication.ParseConfiguredTokens(["tenant-a:tok:bogusrole"], null));

        await using var app = await CrawlerCliApplication.BuildServeWebApplicationAsync(
            new CrawlerCliApplication.ServeHostOptions
            {
                Role = "all",
                Storage = "sqlite",
                ConnectionString = Path.Combine(storeDir, "sec-host.db"),
                Urls = "http://127.0.0.1:0",
                StorePath = storeDir,
                EnableAuthentication = true,
                AuthTokens = parsedTokens,
                AllowedArtifactRoots = [allowedDir],
                AllowedLoopbackTargetPorts = [workload.Port],
                WorkerId = "sec-host-1",
            },
            configureBuilder: b =>
            {
                // Keep upload cap tight (256 KiB) for fast oversized-upload rejection testing (WP09-03).
                var cpDescriptor = b.Services.Last(static s => s.ServiceType == typeof(ControlPlaneOptions));
                if (cpDescriptor.ImplementationInstance is ControlPlaneOptions cpOpts)
                {
                    cpOpts.MaxDevPackageUploadBytes = 256 * 1024;
                }
            });

        Crawler.Generated.Crawler_Tests_Integration.GeneratedSpiderRegistry.Instance.Register(
            app.Services.GetRequiredService<SpiderRegistrationRegistry>());

        await app.StartAsync();
        try
        {
            var baseUri = new Uri(app.Services.GetRequiredService<IServer>().Features.Get<IServerAddressesFeature>()!.Addresses.Single());
            using var anonHttp = new HttpClient { BaseAddress = baseUri, Timeout = TimeSpan.FromSeconds(15) };
            using var tenantAHttp = CreateAuthHttpClient(baseUri, "sec:with:colons");
            using var tenantBHttp = CreateAuthHttpClient(baseUri, "tok-b-secret");
            using var readOnlyAHttp = CreateAuthHttpClient(baseUri, "tok-a-readonly");
            using var opsHttp = CreateAuthHttpClient(baseUri, "ops:super:secret");

            // 1. WP09-01: Spoofing Content-Type: application/grpc on /metrics & /v1/spiders MUST return 401!
            using (var spoofMetricsReq = new HttpRequestMessage(HttpMethod.Get, "/metrics") { Content = new ByteArrayContent([]) })
            {
                spoofMetricsReq.Content.Headers.ContentType = new MediaTypeHeaderValue("application/grpc");
                using var resp = await anonHttp.SendAsync(spoofMetricsReq);
                Assert.Equal(HttpStatusCode.Unauthorized, resp.StatusCode);
            }

            using (var spoofSpidersReq = new HttpRequestMessage(HttpMethod.Get, "/v1/spiders") { Content = new ByteArrayContent([]) })
            {
                spoofSpidersReq.Content.Headers.ContentType = new MediaTypeHeaderValue("application/grpc");
                using var resp = await anonHttp.SendAsync(spoofSpidersReq);
                Assert.Equal(HttpStatusCode.Unauthorized, resp.StatusCode);
            }

            // WP09-01: Trailing slash on /metrics/ MUST NOT bypass auth or operator guards!
            Assert.Equal(HttpStatusCode.Unauthorized, (await anonHttp.GetAsync("/metrics/")).StatusCode);
            Assert.Equal(HttpStatusCode.Forbidden, (await tenantAHttp.GetAsync("/metrics/")).StatusCode);
            Assert.Equal(HttpStatusCode.OK, (await opsHttp.GetAsync("/metrics/")).StatusCode);

            // 2. WP09-02: Cross-tenant POST /v1/plans hijack with Tenant A's planId MUST return 409 Conflict!
            const string sharedPlanId = "plan-tenant-a-owned-001";
            using (var createA = await PostJsonWithHeadersAsync(
                tenantAHttp,
                "/v1/plans",
                new
                {
                    planId = sharedPlanId,
                    spiderId = "d09.pgcatalog",
                    cronExpression = "*/10 * * * *",
                    enabled = true,
                }))
            {
                Assert.Equal(HttpStatusCode.Created, createA.StatusCode);
            }

            using (var hijackB = await PostJsonWithHeadersAsync(
                tenantBHttp,
                "/v1/plans",
                new
                {
                    planId = sharedPlanId,
                    spiderId = "d09.pgcatalog",
                    cronExpression = "* * * * *",
                    enabled = true,
                }))
            {
                Assert.Equal(HttpStatusCode.Conflict, hijackB.StatusCode);
                var body = await hijackB.Content.ReadAsStringAsync();
                Assert.Contains("plan_already_exists", body, StringComparison.Ordinal);
            }

            using (var verifyA = await tenantAHttp.GetAsync($"/v1/plans/{sharedPlanId}"))
            {
                Assert.Equal(HttpStatusCode.OK, verifyA.StatusCode);
                using var doc = JsonDocument.Parse(await verifyA.Content.ReadAsStringAsync());
                Assert.Equal("tenant-a", doc.RootElement.GetProperty("tenantId").GetString());
                Assert.Equal("*/10 * * * *", doc.RootElement.GetProperty("cronExpression").GetString());
            }

            // 3. WP09-03: Arbitrary local filesystem path blocked for non-operators on dev packages AND outside AllowedArtifactRoots on POST /v1/spiders!
            string devSessionId;
            using (var devCreate = await PostJsonWithHeadersAsync(tenantAHttp, "/v1/dev/sessions", new { developerId = "alice" }))
            {
                Assert.Equal(HttpStatusCode.Created, devCreate.StatusCode);
                using var doc = JsonDocument.Parse(await devCreate.Content.ReadAsStringAsync());
                devSessionId = doc.RootElement.GetProperty("sessionId").GetString()!;
            }

            using (var devPathTraversal = await PostJsonWithHeadersAsync(
                tenantAHttp,
                $"/v1/dev/sessions/{devSessionId}/packages",
                new { packagePath = forbiddenDir }))
            {
                Assert.Equal(HttpStatusCode.Forbidden, devPathTraversal.StatusCode);
            }

            using (var registerOutsideRoot = await PostJsonWithHeadersAsync(
                opsHttp,
                "/v1/spiders",
                new { packagePath = forbiddenDir }))
            {
                Assert.Equal(HttpStatusCode.Forbidden, registerOutsideRoot.StatusCode);
            }

            // WP09-03: Crafted ZipSlip archive upload rejected BEFORE extraction with zero escaped files!
            var escapedMarker = Path.Combine(storeDir, "zipslip-escaped-evil.txt");
            if (File.Exists(escapedMarker))
            {
                File.Delete(escapedMarker);
            }

            byte[] zipSlipBytes;
            using (var ms = new MemoryStream())
            {
                using (var zip = new ZipArchive(ms, ZipArchiveMode.Create, leaveOpen: true))
                {
                    var evilEntry = zip.CreateEntry("../../../../../zipslip-escaped-evil.txt");
                    await using var es = evilEntry.Open();
                    await es.WriteAsync(Encoding.UTF8.GetBytes("pwned"));
                }

                zipSlipBytes = ms.ToArray();
            }

            using (var zipReq = new HttpRequestMessage(HttpMethod.Post, $"/v1/dev/sessions/{devSessionId}/packages")
            {
                Content = new ByteArrayContent(zipSlipBytes),
            })
            {
                zipReq.Content.Headers.ContentType = new MediaTypeHeaderValue("application/zip");
                using var resp = await tenantAHttp.SendAsync(zipReq);
                Assert.Equal(HttpStatusCode.UnprocessableEntity, resp.StatusCode);
                Assert.False(File.Exists(escapedMarker));
            }

            // WP09-03: Oversized upload stream (> MaxDevPackageUploadBytes = 256 KiB) rejected with 400 payload_too_large!
            using (var bigReq = new HttpRequestMessage(HttpMethod.Post, $"/v1/dev/sessions/{devSessionId}/packages")
            {
                Content = new ByteArrayContent(new byte[300 * 1024]),
            })
            {
                bigReq.Content.Headers.ContentType = new MediaTypeHeaderValue("application/zip");
                using var resp = await tenantAHttp.SendAsync(bigReq);
                Assert.Equal(HttpStatusCode.BadRequest, resp.StatusCode);
                var body = await resp.Content.ReadAsStringAsync();
                Assert.Contains("payload_too_large", body, StringComparison.Ordinal);
            }

            // 4. WP09-04: Non-operator PATCH /v1/resource-policies/tenant/{ownId} MUST return 403 Forbidden!
            using (var selfEscalate = await SendJsonAsync(
                tenantAHttp,
                HttpMethod.Patch,
                "/v1/resource-policies/tenant/tenant-a",
                new { resourceKind = "RequestConcurrency", limit = 999_999, burstCapacity = 999_999, windowSeconds = 1 }))
            {
                Assert.Equal(HttpStatusCode.Forbidden, selfEscalate.StatusCode);
            }

            // 5. WP09-10: Read-only scoped token (`runs:read,spiders:read`) can read Runs & Spiders, CANNOT mutate or invoke!
            string runIdA;
            using (var createdRun = await PostJsonWithHeadersAsync(
                tenantAHttp,
                "/v1/runs",
                new
                {
                    spiderId = "d09.pgcatalog",
                    seal = false,
                    producerId = "scope-test",
                }))
            {
                Assert.Equal(HttpStatusCode.Created, createdRun.StatusCode);
                using var doc = JsonDocument.Parse(await createdRun.Content.ReadAsStringAsync());
                runIdA = doc.RootElement.GetProperty("runId").GetString()!;
            }

            Assert.Equal(HttpStatusCode.OK, (await readOnlyAHttp.GetAsync("/v1/spiders")).StatusCode);
            Assert.Equal(HttpStatusCode.OK, (await readOnlyAHttp.GetAsync($"/v1/runs/{runIdA}")).StatusCode);

            using (var roCreate = await PostJsonWithHeadersAsync(readOnlyAHttp, "/v1/runs", new { spiderId = "d09.pgcatalog" }))
            {
                Assert.Equal(HttpStatusCode.Forbidden, roCreate.StatusCode);
            }

            using (var roPause = await PostJsonWithHeadersAsync(readOnlyAHttp, $"/v1/runs/{runIdA}/pause", new { mode = "GracefulDrain" }))
            {
                Assert.Equal(HttpStatusCode.Forbidden, roPause.StatusCode);
            }

            using (var roInvoke = await PostJsonWithHeadersAsync(
                readOnlyAHttp,
                "/v1/spiders/d09.pgcatalog/operations/catalog.query/invoke",
                new { input = new { baseUrl = workloadUrl } }))
            {
                Assert.Equal(HttpStatusCode.Forbidden, roInvoke.StatusCode);
            }

            // 6. WP09-R2-02: Private (IsPublic = false) operations MUST be rejected with 403 Forbidden across
            //    POST /v1/runs, POST /v1/runs/{id}/tasks, PATCH /v1/plans/{id}, and /invoke!
            using (var privCreateRun = await PostJsonWithHeadersAsync(
                tenantAHttp,
                "/v1/runs",
                new
                {
                    spiderId = "d09.pgcatalog",
                    seal = true,
                    initialTasks = new[]
                    {
                        new { taskKind = "Operation", operationName = "internal.secret_op", input = new { baseUrl = workloadUrl } },
                    },
                }))
            {
                Assert.Equal(HttpStatusCode.Forbidden, privCreateRun.StatusCode);
            }

            using (var privSubmitTask = await PostJsonWithHeadersAsync(
                tenantAHttp,
                $"/v1/runs/{runIdA}/tasks",
                new
                {
                    tasks = new[]
                    {
                        new { taskKind = "Operation", operationName = "internal.secret_op", input = new { baseUrl = workloadUrl } },
                    },
                }))
            {
                Assert.Equal(HttpStatusCode.Forbidden, privSubmitTask.StatusCode);
            }

            using (var privPatchPlan = await SendJsonAsync(
                tenantAHttp,
                HttpMethod.Patch,
                $"/v1/plans/{sharedPlanId}",
                new { operationName = "internal.secret_op" }))
            {
                Assert.Equal(HttpStatusCode.Forbidden, privPatchPlan.StatusCode);
            }

            using (var privInvoke = await PostJsonWithHeadersAsync(
                tenantAHttp,
                "/v1/spiders/d09.pgcatalog/operations/internal.secret_op/invoke",
                new { input = new { baseUrl = workloadUrl } }))
            {
                Assert.Equal(HttpStatusCode.Forbidden, privInvoke.StatusCode);
            }

            // 7. WP09-R2-04: POST /v1/runs/{id}/pause with stale expectedRevision MUST return 409 Conflict (revision_mismatch)!
            using (var stalePause = await PostJsonWithHeadersAsync(
                tenantAHttp,
                $"/v1/runs/{runIdA}/pause",
                new { mode = "GracefulDrain", expectedRevision = 999_999L }))
            {
                Assert.Equal(HttpStatusCode.Conflict, stalePause.StatusCode);
                var body = await stalePause.Content.ReadAsStringAsync();
                Assert.Contains("revision_mismatch", body, StringComparison.Ordinal);
            }

            // 8. WP09-R2-03: NTFS junction / reparse point inside AllowedArtifactRoots escaping to forbiddenDir MUST return 403 Forbidden!
            if (OperatingSystem.IsWindows())
            {
                var junctionPath = Path.Combine(allowedDir, "escape-junction");
                if (!Directory.Exists(junctionPath))
                {
                    var psi = new ProcessStartInfo("cmd.exe", $"/c mklink /J \"{junctionPath}\" \"{forbiddenDir}\"")
                    {
                        CreateNoWindow = true,
                        UseShellExecute = false,
                        RedirectStandardOutput = true,
                        RedirectStandardError = true,
                    };
                    using var proc = Process.Start(psi);
                    proc?.WaitForExit(5000);
                }

                if (Directory.Exists(junctionPath))
                {
                    try
                    {
                        using var juncResp = await PostJsonWithHeadersAsync(
                            opsHttp,
                            "/v1/spiders",
                            new { packagePath = junctionPath });
                        Assert.Equal(HttpStatusCode.Forbidden, juncResp.StatusCode);
                    }
                    finally
                    {
                        // Remove junction itself (never recurse into target!).
                        Directory.Delete(junctionPath, recursive: false);
                    }
                }
            }
        }
        finally
        {
            await app.StopAsync();
        }
    }

    [Fact]
    public async Task WP09_ConcurrencyDurabilityProtocol_ConcurrentInvoke_LeaseRenewal_ShutdownRelease_WebhookHmac_ScheduledPlan_SseSnapshot_AndGrpcMetrics()
    {
        // Covers WP09-06, WP09-07, WP09-09, WP09-12 in real SQLite WAL + HTTP + HTTP/2 gRPC + loopback Webhook receiver!
        await using var workload = await WorkloadServerApp.StartAsync(new WorkloadServerOptions());
        var workloadUrl = workload.BaseAddress.ToString().TrimEnd('/');

        // Local loopback webhook receiver capturing body + X-Crawler-Signature header!
        var webhookReceivedTcs = new TaskCompletionSource<(string Body, string? Signature, string? EventType)>(
            TaskCreationOptions.RunContinuationsAsynchronously);
        var webhookBuilder = WebApplication.CreateBuilder();
        webhookBuilder.WebHost.UseUrls("http://127.0.0.1:0");
        await using var webhookApp = webhookBuilder.Build();
        webhookApp.MapPost("/hook", async (HttpContext ctx) =>
        {
            using var reader = new StreamReader(ctx.Request.Body, Encoding.UTF8);
            var body = await reader.ReadToEndAsync();
            var sig = ctx.Request.Headers["X-Crawler-Signature"].FirstOrDefault();
            var evtType = ctx.Request.Headers["X-Crawler-Event-Type"].FirstOrDefault();
            webhookReceivedTcs.TrySetResult((body, sig, evtType));
            return Results.Ok(new { received = true });
        });
        await webhookApp.StartAsync();

        var webhookUri = new Uri(webhookApp.Services.GetRequiredService<IServer>().Features.Get<IServerAddressesFeature>()!.Addresses.Single());
        const string webhookSecret = "wp09-hmac-secret-key-2026!";

        var storeDir = Path.Combine(_tempRoot, "proto-store");
        var dbPath = Path.Combine(storeDir, "proto-host.db");
        Directory.CreateDirectory(storeDir);

        try
        {
            await using (var app = await CrawlerCliApplication.BuildServeWebApplicationAsync(
                new CrawlerCliApplication.ServeHostOptions
                {
                    Role = "all",
                    Storage = "sqlite",
                    ConnectionString = dbPath,
                    Urls = "http://127.0.0.1:0",
                    GrpcUrls = "http://127.0.0.1:0",
                    StorePath = storeDir,
                    EnableAuthentication = true,
                    AuthTokens =
                    [
                        new ConfiguredTenantToken("tok-proto-a", "tenant-a", "svc-a", IsOperator: false),
                        new ConfiguredTenantToken("tok-proto-ops", "ops", "admin", IsOperator: true),
                    ],
                    AllowedLoopbackTargetPorts = [workload.Port],
                    AllowedLoopbackWebhookPorts = [webhookUri.Port],
                    WebhookSecrets = new Dictionary<string, string>(StringComparer.Ordinal) { ["hook-secret-ref"] = webhookSecret },
                    TaskLeaseDurationMs = 1200, // Short 1.2s lease to prove batch lease renewal on 2.4s task!
                    WorkerId = "proto-worker-1",
                }))
            {
                Crawler.Generated.Crawler_Tests_Integration.GeneratedSpiderRegistry.Instance.Register(
                    app.Services.GetRequiredService<SpiderRegistrationRegistry>());

                await app.StartAsync();
                try
                {
                    var addrs = app.Services.GetRequiredService<IServer>().Features.Get<IServerAddressesFeature>()!.Addresses.ToArray();
                    var httpUri = new Uri(addrs[0]);
                    var grpcUri = new Uri(addrs[1]);

                    using var httpA = CreateAuthHttpClient(httpUri, "tok-proto-a");
                    using var httpOps = CreateAuthHttpClient(httpUri, "tok-proto-ops");
                    using var clientA = new CrawlerRemoteHttpClient(httpUri, "tok-proto-a", TimeSpan.FromSeconds(30));
                    using var grpcA = new CrawlerRemoteGrpcClient(grpcUri, "tok-proto-a");

                    // 1. WP09-07: Register HMAC-signed Webhook subscription -> will receive async outbox delivery!
                    string webhookSubId;
                    using (var subResp = await PostJsonWithHeadersAsync(
                        httpA,
                        "/v1/subscriptions",
                        new
                        {
                            targetKind = "Webhook",
                            targetAddress = $"{webhookUri.ToString().TrimEnd('/')}/hook",
                            eventTypes = new[] { "task.succeeded" },
                            secretRef = "hook-secret-ref",
                            enabled = true,
                        }))
                    {
                        Assert.Equal(HttpStatusCode.Created, subResp.StatusCode);
                        using var doc = JsonDocument.Parse(await subResp.Content.ReadAsStringAsync());
                        webhookSubId = doc.RootElement.GetProperty("subscriptionId").GetString()!;
                    }

                    // 2. WP09-06: Concurrent duplicate /invoke with identical Idempotency-Key MUST NOT 409 idempotency_in_progress
                    //    and MUST execute only ONCE against upstream WorkloadServerApp!
                    var reqsBefore = workload.Telemetry.TotalPhysicalRequests;
                    var concurrentKey = $"idem-race-{Guid.NewGuid():N}";
                    var payloadJson = JsonSerializer.Serialize(new
                    {
                        input = new { baseUrl = workloadUrl, cursor = 0, pageSize = 1, delayMs = 450 },
                        waitTimeoutMs = 10_000,
                    });

                    async Task<(HttpStatusCode Status, string Body, string? Location, string? Replayed)> SendConcurrentInvokeAsync()
                    {
                        using var req = new HttpRequestMessage(HttpMethod.Post, "/v1/spiders/d09.pgcatalog/operations/catalog.query/invoke")
                        {
                            Content = new StringContent(payloadJson, Encoding.UTF8, "application/json"),
                        };
                        req.Headers.TryAddWithoutValidation("Idempotency-Key", concurrentKey);
                        using var resp = await httpA.SendAsync(req);
                        var body = await resp.Content.ReadAsStringAsync();
                        var loc = resp.Headers.Location?.ToString();
                        var rep = resp.Headers.TryGetValues("X-Idempotency-Replayed", out var vals) ? vals.FirstOrDefault() : null;
                        return (resp.StatusCode, body, loc, rep);
                    }

                    var t1 = SendConcurrentInvokeAsync();
                    await Task.Delay(60); // Ensure t1 claims & seals idempotency before sync wait completes.
                    var t2 = SendConcurrentInvokeAsync();
                    var both = await Task.WhenAll(t1, t2);

                    Assert.All(both, static r => Assert.True(
                        r.Status is HttpStatusCode.OK or HttpStatusCode.Accepted,
                        $"Expected 200 or 202 (ZERO 409 idempotency_in_progress), got {(int)r.Status}: {r.Body}"));
                    Assert.All(both, static r => Assert.False(string.IsNullOrWhiteSpace(r.Location)));

                    using var doc1 = JsonDocument.Parse(both[0].Body);
                    using var doc2 = JsonDocument.Parse(both[1].Body);
                    var sharedInvId = doc1.RootElement.GetProperty("invocationId").GetString()!;
                    Assert.Equal(sharedInvId, doc2.RootElement.GetProperty("invocationId").GetString());
                    Assert.Contains(both, static r => string.Equals(r.Replayed, "true", StringComparison.OrdinalIgnoreCase));

                    // Wait for terminal completion and verify strictly 1 upstream HTTP hit!
                    var terminalInv = await PollUntilAsync(
                        () => clientA.GetInvocationAsync(sharedInvId),
                        static i => i.Completed,
                        TimeSpan.FromSeconds(10));
                    Assert.Equal("Succeeded", terminalInv.TaskState);
                    Assert.Equal(reqsBefore + 1, workload.Telemetry.TotalPhysicalRequests);

                    // Verify POST /v1/runs idempotent replay ALSO restores Location + X-Idempotency-Replayed!
                    var runIdemKey = $"idem-run-loc-{Guid.NewGuid():N}";
                    var runBodyJson = JsonSerializer.Serialize(new { spiderId = "d09.pgcatalog", seal = false, producerId = "loc-p" });
                    async Task<(HttpStatusCode Status, string? Location, string? Replayed, string RunId)> SendCreateRunIdemAsync()
                    {
                        using var req = new HttpRequestMessage(HttpMethod.Post, "/v1/runs")
                        {
                            Content = new StringContent(runBodyJson, Encoding.UTF8, "application/json"),
                        };
                        req.Headers.TryAddWithoutValidation("Idempotency-Key", runIdemKey);
                        using var resp = await httpA.SendAsync(req);
                        var txt = await resp.Content.ReadAsStringAsync();
                        using var d = JsonDocument.Parse(txt);
                        var rid = d.RootElement.GetProperty("runId").GetString()!;
                        var loc = resp.Headers.Location?.ToString();
                        var rep = resp.Headers.TryGetValues("X-Idempotency-Replayed", out var v) ? v.FirstOrDefault() : null;
                        return (resp.StatusCode, loc, rep, rid);
                    }

                    var cr1 = await SendCreateRunIdemAsync();
                    var cr2 = await SendCreateRunIdemAsync();
                    Assert.Equal(HttpStatusCode.Created, cr1.Status);
                    Assert.Equal(HttpStatusCode.Created, cr2.Status);
                    Assert.Equal(cr1.RunId, cr2.RunId);
                    Assert.Equal($"/v1/runs/{cr1.RunId}", cr1.Location);
                    Assert.Equal($"/v1/runs/{cr1.RunId}", cr2.Location);
                    Assert.Equal("true", cr2.Replayed);

                    // 3. WP09-07: Verify async Webhook outbox delivered valid HMAC-SHA256 signature & persisted Delivered record!
                    var (hookBody, hookSig, hookEventType) = await webhookReceivedTcs.Task.WaitAsync(TimeSpan.FromSeconds(10));
                    Assert.Equal("task.succeeded", hookEventType);
                    var expectedHmac = "sha256=" + Convert.ToHexStringLower(
                        HMACSHA256.HashData(Encoding.UTF8.GetBytes(webhookSecret), Encoding.UTF8.GetBytes(hookBody)));
                    Assert.Equal(expectedHmac, hookSig);

                    var delDelivered = false;
                    var delDeadline = DateTimeOffset.UtcNow.AddSeconds(5);
                    while (!delDelivered && DateTimeOffset.UtcNow < delDeadline)
                    {
                        var delText = await httpA.GetStringAsync($"/v1/subscriptions/{webhookSubId}/deliveries");
                        if (delText.Contains("\"Delivered\"", StringComparison.Ordinal) &&
                            delText.Contains("200", StringComparison.Ordinal))
                        {
                            delDelivered = true;
                            break;
                        }

                        await Task.Delay(50);
                    }

                    Assert.True(delDelivered, "Expected durable Delivered webhook record with HTTP 200 in /deliveries.");

                    // 4. WP09-07: Batch Lease Renewal keeps a 2.4s task alive across a 1.2s lease duration (1 attempt, Succeeded)!
                    var longTaskInv = await clientA.InvokeOperationAsync(
                        "d09.pgcatalog",
                        "catalog.query",
                        new RemoteInvokeRequest(
                            Input: new { baseUrl = workloadUrl, cursor = 1, pageSize = 1, delayMs = 2400 },
                            BusinessKey: "bk-lease-renewal",
                            WaitTimeoutMs: 12_000,
                            MaxAttempts: 1));
                    Assert.Equal(200, longTaskInv.StatusCode);
                    Assert.Equal("Succeeded", longTaskInv.TaskState);
                    Assert.Equal(1, longTaskInv.AttemptCount);

                    // 5. WP09-07: Scheduled OneShot Plan with entry OperationName seeds & executes a Spider task to completion!
                    var planReqCountBefore = workload.Telemetry.TotalPhysicalRequests;
                    using (var planResp = await PostJsonWithHeadersAsync(
                        httpA,
                        "/v1/plans",
                        new
                        {
                            spiderId = "d09.pgcatalog",
                            scheduleKind = "OneShot",
                            oneShotAtUtc = DateTimeOffset.UtcNow.AddSeconds(-1),
                            operationName = "catalog.query",
                            input = new { baseUrl = workloadUrl, cursor = 2, pageSize = 1 },
                            enabled = true,
                        }))
                    {
                        Assert.Equal(HttpStatusCode.Created, planResp.StatusCode);
                    }

                    // Wait for HostTriggerSchedulerService -> SeedScheduledPlanRunAsync -> HostTaskWorkerService execution!
                    var deadline = DateTimeOffset.UtcNow.AddSeconds(10);
                    while (workload.Telemetry.TotalPhysicalRequests <= planReqCountBefore && DateTimeOffset.UtcNow < deadline)
                    {
                        await Task.Delay(50);
                    }

                    Assert.True(
                        workload.Telemetry.TotalPhysicalRequests > planReqCountBefore,
                        "Scheduled OneShot Plan with EntryOperationName failed to seed and execute Spider task!");

                    // 6. WP09-09: Raw SSE wire check — `event: snapshot` frame MUST omit `id:` while `event: delta` MUST carry `id:`!
                    using (var sseReq = new HttpRequestMessage(HttpMethod.Get, $"/v1/runs/{longTaskInv.RunId}/events"))
                    using (var sseResp = await httpA.SendAsync(sseReq, HttpCompletionOption.ResponseHeadersRead))
                    {
                        Assert.Equal(HttpStatusCode.OK, sseResp.StatusCode);
                        await using var stream = await sseResp.Content.ReadAsStreamAsync();
                        using var reader = new StreamReader(stream, Encoding.UTF8);

                        var snapshotLines = new List<string>();
                        var deltaLines = new List<string>();
                        var currentFrame = new List<string>();
                        using var readCts = new CancellationTokenSource(TimeSpan.FromSeconds(5));
                        while (!readCts.IsCancellationRequested && (snapshotLines.Count == 0 || deltaLines.Count == 0))
                        {
                            var line = await reader.ReadLineAsync(readCts.Token);
                            if (line is null)
                            {
                                break;
                            }

                            if (line.Length == 0)
                            {
                                if (currentFrame.Contains("event: snapshot"))
                                {
                                    snapshotLines.AddRange(currentFrame);
                                }
                                else if (currentFrame.Contains("event: delta"))
                                {
                                    deltaLines.AddRange(currentFrame);
                                }

                                currentFrame.Clear();
                            }
                            else
                            {
                                currentFrame.Add(line);
                            }
                        }

                        Assert.NotEmpty(snapshotLines);
                        Assert.DoesNotContain(snapshotLines, static l => l.StartsWith("id:", StringComparison.Ordinal));
                        Assert.NotEmpty(deltaLines);
                        Assert.Contains(deltaLines, static l => l.StartsWith("id: ", StringComparison.Ordinal));
                    }

                    // 7. WP09-06 & WP09-12: gRPC PauseRun idempotency, invalid JSON -> InvalidArgument, AND accurate gRPC error metrics!
                    var gPauseKey = $"grpc-pause-{Guid.NewGuid():N}";
                    var gPause1 = await grpcA.PauseRunAsync(cr1.RunId, "GracefulDrain", idempotencyKey: gPauseKey);
                    var gPause2 = await grpcA.PauseRunAsync(cr1.RunId, "GracefulDrain", idempotencyKey: gPauseKey);
                    Assert.Equal(gPause1.OperationId, gPause2.OperationId);

                    // Invalid JSON sent directly on gRPC InvokeOperation MUST map to StatusCode.InvalidArgument (NOT Internal)!
                    var badJsonPayload = new Crawler.Hosting.Grpc.V1.InvokeOperationGrpcRequest
                    {
                        SpiderId = "d09.pgcatalog",
                        OperationName = "catalog.query",
                        InputJson = "{not-valid-json",
                    }.ToByteArray();
                    using var rawGrpcChannel = Grpc.Net.Client.GrpcChannel.ForAddress(grpcUri);
                    var rawInvoker = rawGrpcChannel.CreateCallInvoker();
                    var rawMethod = new Method<byte[], byte[]>(
                        MethodType.Unary,
                        "crawler.v1.CrawlerControlService",
                        "InvokeOperation",
                        Marshallers.Create(static b => b, static b => b),
                        Marshallers.Create(static b => b, static b => b));
                    var headers = new Metadata { { "authorization", "Bearer tok-proto-a" } };
                    var invalidJsonEx = await Assert.ThrowsAsync<RpcException>(async () =>
                    {
                        using var call = rawInvoker.AsyncUnaryCall(rawMethod, null, new CallOptions(headers), badJsonPayload);
                        await call.ResponseAsync;
                    });
                    Assert.Equal(StatusCode.InvalidArgument, invalidJsonEx.StatusCode);

                    // Scrape /metrics and verify gRPC interceptor recorded status_class="4xx" for kind="grpc" (WP09-12)!
                    var metricsText = await httpOps.GetStringAsync("/metrics");
                    Assert.Contains("kind=\"grpc\"", metricsText, StringComparison.Ordinal);
                    Assert.Contains("status_class=\"4xx\"", metricsText, StringComparison.Ordinal);
                }
                finally
                {
                    await app.StopAsync();
                }
            }

            // 8. WP09-07: Graceful shutdown releases buffered/executing leased tasks back to Ready immediately (0 left Leased)!
            var shutdownDbPath = Path.Combine(storeDir, "shutdown-release.db");
            string shutdownRunId;
            await using (var slowApp = await CrawlerCliApplication.BuildServeWebApplicationAsync(
                new CrawlerCliApplication.ServeHostOptions
                {
                    Role = "all",
                    Storage = "sqlite",
                    ConnectionString = shutdownDbPath,
                    Urls = "http://127.0.0.1:0",
                    StorePath = storeDir,
                    EnableAuthentication = false,
                    AllowedLoopbackTargetPorts = [workload.Port],
                    WorkerId = "shutdown-worker-1",
                },
                configureBuilder: b =>
                {
                    var cpDesc = b.Services.Last(static s => s.ServiceType == typeof(ControlPlaneOptions));
                    if (cpDesc.ImplementationInstance is ControlPlaneOptions cpOpts)
                    {
                        cpOpts.WorkerMaxConcurrentTasks = 1;
                        cpOpts.TaskLeaseDuration = TimeSpan.FromMinutes(5);
                    }
                }))
            {
                Crawler.Generated.Crawler_Tests_Integration.GeneratedSpiderRegistry.Instance.Register(
                    slowApp.Services.GetRequiredService<SpiderRegistrationRegistry>());

                await slowApp.StartAsync();
                var slowUri = new Uri(slowApp.Services.GetRequiredService<IServer>().Features.Get<IServerAddressesFeature>()!.Addresses.Single());
                using var slowClient = new CrawlerRemoteHttpClient(slowUri, timeout: TimeSpan.FromSeconds(15));

                var created = await slowClient.CreateRunAsync(new RemoteCreateRunRequest(
                    SpiderId: "d09.pgcatalog",
                    Seal: false,
                    ProducerId: "shutdown-p",
                    InitialTasks:
                    [
                        new RemoteTaskInput(TaskKind: "Operation", OperationName: "catalog.query", Input: new { baseUrl = workloadUrl, delayMs = 4000 }, BusinessKey: "sd-1"),
                        new RemoteTaskInput(TaskKind: "Operation", OperationName: "catalog.query", Input: new { baseUrl = workloadUrl, delayMs = 4000 }, BusinessKey: "sd-2"),
                        new RemoteTaskInput(TaskKind: "Operation", OperationName: "catalog.query", Input: new { baseUrl = workloadUrl, delayMs = 4000 }, BusinessKey: "sd-3"),
                        new RemoteTaskInput(TaskKind: "Operation", OperationName: "catalog.query", Input: new { baseUrl = workloadUrl, delayMs = 4000 }, BusinessKey: "sd-4"),
                    ]));
                shutdownRunId = created.RunId;

                // Wait until at least 1 task is leased & executing.
                _ = await PollUntilAsync(
                    () => slowClient.GetRunProgressAsync(shutdownRunId),
                    static p => p.Leased > 0 || p.Active > 0,
                    TimeSpan.FromSeconds(5));

                await slowApp.StopAsync();
            }

            // Reopen SQLite DB directly -> ALL unfinished tasks MUST have been released back to Ready (Leased == 0)!
            using (var reopened = new SqliteFrontierStore(SqlitePersistenceOptions.FromDatabasePath(shutdownDbPath)))
            {
                await reopened.MigrateAsync();
                var progressAfterStop = await reopened.GetProgressAsync(new RunId(shutdownRunId));
                Assert.Equal(0, progressAfterStop.Leased);
                Assert.True(progressAfterStop.Ready > 0, $"Expected released Ready tasks after graceful stop, got Ready={progressAfterStop.Ready}, Leased={progressAfterStop.Leased}");
            }
        }
        finally
        {
            await webhookApp.StopAsync();
        }
    }

    private static async Task<(string SpiderId, string ArchivePath)> BuildD09PluginPackageAsync(
        string workspaceDir,
        string packagesOutDir)
    {
        var repoRoot = FindRepositoryRoot();
        var scaffold = SpiderProjectScaffolder.CreateSpiderProject("D09Catalog", workspaceDir, localFrameworkRepoRoot: repoRoot);

        // Replace generated Spider source with our real D09 acceptance Spider calling live WorkloadServerApp!
        var spiderCode = """
using System.Globalization;
using System.Text.Json;
using Crawler.Abstractions.Execution;
using Crawler.Sdk.Attributes;
using Crawler.Sdk.Context;
using Crawler.Sdk.Http;
using Crawler.Sdk.Spiders;

namespace D09Catalog.Spider;

public sealed record CatalogQueryInput(string BaseUrl, int Cursor = 0, int PageSize = 2);
public sealed record CatalogQueryOutput(string FirstSku, string FirstTitle, decimal FirstPrice, int ItemCount);

public sealed record SlowInput(string BaseUrl, int DelayMs = 300, string Tag = "slow");
public sealed record SlowOutput(string Tag, string FirstSku, bool Completed);

public sealed record LargeInput(int SizeBytes = 4096, string Label = "large");
public sealed record LargeOutput(string Label, string Blob);

public sealed record FlakyInput(string BaseUrl, int FailUpToAttempt = 1);
public sealed record FlakyOutput(string FirstSku, long AttemptEpoch);

[Spider("d09catalog", Version = "1.0.0", Description = "D09 real out-of-process control plane acceptance spider", Capabilities = ["http"])]
public sealed class D09CatalogSpider : global::Crawler.Sdk.Spiders.Spider
{
    [SpiderOperation("catalog.query", SchemaVersion = 1, IsPublic = true, Idempotency = IdempotencyClass.SafeIdempotent)]
    public async ValueTask<CatalogQueryOutput> QueryAsync(CatalogQueryInput input, CrawlContext ctx, CancellationToken ct)
    {
        var url = string.Create(
            CultureInfo.InvariantCulture,
            $"{input.BaseUrl.TrimEnd('/')}/api/catalog?cursor={input.Cursor}&pageSize={input.PageSize}");

        var doc = await ctx.Http.SendJsonAsync<JsonElement>(Request.Get("src-d09", url), ct: ct).ConfigureAwait(false);
        var items = doc.GetProperty("items");
        var first = items[0];
        return new CatalogQueryOutput(
            FirstSku: first.GetProperty("sku").GetString()!,
            FirstTitle: first.GetProperty("title").GetString()!,
            FirstPrice: first.GetProperty("price").GetDecimal(),
            ItemCount: items.GetArrayLength());
    }

    [SpiderOperation("catalog.slow", SchemaVersion = 1, IsPublic = true, Idempotency = IdempotencyClass.SafeIdempotent)]
    public async ValueTask<SlowOutput> SlowAsync(SlowInput input, CrawlContext ctx, CancellationToken ct)
    {
        if (input.DelayMs > 0)
        {
            await Task.Delay(input.DelayMs, ct).ConfigureAwait(false);
        }

        var url = $"{input.BaseUrl.TrimEnd('/')}/api/catalog?cursor=0&pageSize=1";
        var doc = await ctx.Http.SendJsonAsync<JsonElement>(Request.Get("src-d09", url), ct: ct).ConfigureAwait(false);
        var firstSku = doc.GetProperty("items")[0].GetProperty("sku").GetString()!;
        return new SlowOutput(input.Tag, firstSku, true);
    }

    [SpiderOperation("catalog.large", SchemaVersion = 1, IsPublic = true, Idempotency = IdempotencyClass.SafeIdempotent)]
    public ValueTask<LargeOutput> LargeAsync(LargeInput input, CrawlContext ctx, CancellationToken ct)
    {
        var blob = new string('X', Math.Max(1, input.SizeBytes));
        return ValueTask.FromResult(new LargeOutput(input.Label, blob));
    }

    [SpiderOperation("catalog.flaky", SchemaVersion = 1, IsPublic = true, Idempotency = IdempotencyClass.SafeIdempotent)]
    public async ValueTask<FlakyOutput> FlakyAsync(FlakyInput input, CrawlContext ctx, CancellationToken ct)
    {
        if (ctx.Attempt.Value <= input.FailUpToAttempt)
        {
            throw new InvalidOperationException($"Simulated deterministic failure on attempt {ctx.Attempt.Value}.");
        }

        var url = $"{input.BaseUrl.TrimEnd('/')}/api/catalog?cursor=0&pageSize=1";
        var doc = await ctx.Http.SendJsonAsync<JsonElement>(Request.Get("src-d09", url), ct: ct).ConfigureAwait(false);
        var firstSku = doc.GetProperty("items")[0].GetProperty("sku").GetString()!;
        return new FlakyOutput(firstSku, ctx.Attempt.Value);
    }
}
""";
        await File.WriteAllTextAsync(scaffold.SpiderSourceFilePath, spiderCode, new UTF8Encoding(false));

        // Update spider.json manifest to declare all 4 operations.
        var parsedManifest = SpiderManifestValidator.ParseAndValidateFile(scaffold.ManifestFilePath);
        Assert.True(parsedManifest.IsValid);
        var updatedManifest = parsedManifest.Manifest! with
        {
            Spiders =
            [
                new SpiderManifestEntry(
                    new SpiderId(scaffold.SpiderId),
                    Operations: ["catalog.query", "catalog.slow", "catalog.large", "catalog.flaky"],
                    Handlers: []),
            ],
        };
        await File.WriteAllTextAsync(
            scaffold.ManifestFilePath,
            SpiderManifestValidator.SerializeCanonical(updatedManifest) + "\n",
            new UTF8Encoding(false));

        // Pack using CrawlerCliApplication (`crawler pack`) so we exercise the real build+pack pipeline!
        using var sw = new StringWriter();
        using var err = new StringWriter();
        var packCode = await CrawlerCliApplication.RunAsync(
            ["pack", "--project", scaffold.ProjectFilePath, "--configuration", "Release", "--output", packagesOutDir],
            sw,
            err);
        Assert.True(packCode == CliJsonOutput.ExitSuccess, $"D09 plugin pack failed ({packCode}): {sw} {err}");

        using var doc = JsonDocument.Parse(sw.ToString());
        var archivePath = doc.RootElement.GetProperty("archivePath").GetString()!;
        return (scaffold.SpiderId, archivePath);
    }

    private static HttpClient CreateAuthHttpClient(Uri baseAddress, string token)
    {
        var client = new HttpClient { BaseAddress = baseAddress, Timeout = TimeSpan.FromSeconds(30) };
        client.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Bearer", token);
        return client;
    }

    private static Task<HttpResponseMessage> PostJsonWithHeadersAsync(HttpClient client, string path, object body) =>
        SendJsonAsync(client, HttpMethod.Post, path, body);

    private static Task<HttpResponseMessage> SendJsonAsync(HttpClient client, HttpMethod method, string path, object body)
    {
        var req = new HttpRequestMessage(method, path)
        {
            Content = new StringContent(JsonSerializer.Serialize(body, WebJson), Encoding.UTF8, "application/json"),
        };
        return client.SendAsync(req);
    }

    private static async Task AssertApiStatusAsync(int expectedStatus, Func<Task> action)
    {
        var ex = await Assert.ThrowsAsync<CrawlerRemoteApiException>(action);
        Assert.Equal(expectedStatus, ex.ResponseStatusCode);
    }

    private static async Task<T> PollUntilAsync<T>(
        Func<ValueTask<T>> query,
        Func<T, bool> predicate,
        TimeSpan timeout)
    {
        var deadline = DateTimeOffset.UtcNow.Add(timeout);
        T last = default!;
        while (DateTimeOffset.UtcNow < deadline)
        {
            last = await query().ConfigureAwait(false);
            if (predicate(last))
            {
                return last;
            }

            await Task.Delay(50).ConfigureAwait(false);
        }

        return last;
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

    private sealed class OutOfProcessHostHandle : IAsyncDisposable
    {
        private readonly Process _process;
        private readonly Task _stdoutDrainTask;
        private readonly Task _stderrDrainTask;
        private readonly StringBuilder _stderr = new();

        private OutOfProcessHostHandle(Process process, Uri httpUri, Uri? grpcUri, Task stdoutDrainTask, Task stderrDrainTask, StringBuilder stderr)
        {
            _process = process;
            HttpUri = httpUri;
            GrpcUri = grpcUri;
            _stdoutDrainTask = stdoutDrainTask;
            _stderrDrainTask = stderrDrainTask;
            _stderr = stderr;
        }

        public Uri HttpUri { get; }

        public Uri? GrpcUri { get; }

        public static async Task<OutOfProcessHostHandle> StartAsync(string[] hostArgs)
        {
            var hostDll = HostAssemblyMarker.Assembly.Location;
            if (!File.Exists(hostDll))
            {
                throw new FileNotFoundException($"Crawler.Host.dll not found at '{hostDll}'.");
            }

            var psi = new ProcessStartInfo(ResolveDotnetExecutable())
            {
                RedirectStandardOutput = true,
                RedirectStandardError = true,
                UseShellExecute = false,
                CreateNoWindow = true,
            };
            psi.ArgumentList.Add(hostDll);
            foreach (var arg in hostArgs)
            {
                psi.ArgumentList.Add(arg);
            }

            var proc = Process.Start(psi)
                ?? throw new InvalidOperationException("Failed to start out-of-process Crawler.Host.");

            var stderrBuf = new StringBuilder();
            var stderrDrain = Task.Run(async () =>
            {
                while (await proc.StandardError.ReadLineAsync().ConfigureAwait(false) is { } line)
                {
                    lock (stderrBuf)
                    {
                        stderrBuf.AppendLine(line);
                    }
                }
            });

            var startupTcs = new TaskCompletionSource<(Uri HttpUri, Uri? GrpcUri)>(TaskCreationOptions.RunContinuationsAsynchronously);
            var stdoutBuf = new StringBuilder();
            var stdoutDrain = Task.Run(async () =>
            {
                var braceDepth = 0;
                var inJson = false;
                while (await proc.StandardOutput.ReadLineAsync().ConfigureAwait(false) is { } line)
                {
                    if (!startupTcs.Task.IsCompleted)
                    {
                        var trimmed = line.Trim();
                        if (!inJson && trimmed.StartsWith('{'))
                        {
                            inJson = true;
                        }

                        if (inJson)
                        {
                            stdoutBuf.AppendLine(line);
                            foreach (var ch in line)
                            {
                                if (ch == '{')
                                {
                                    braceDepth++;
                                }
                                else if (ch == '}')
                                {
                                    braceDepth--;
                                }
                            }

                            if (braceDepth <= 0)
                            {
                                try
                                {
                                    using var doc = JsonDocument.Parse(stdoutBuf.ToString());
                                    var root = doc.RootElement;
                                    if (root.TryGetProperty("ok", out var okProp) && okProp.GetBoolean() &&
                                        root.TryGetProperty("httpUrl", out var httpProp))
                                    {
                                        var httpUrl = new Uri(httpProp.GetString()!);
                                        Uri? grpcUrl = root.TryGetProperty("grpcUrl", out var gProp) && gProp.ValueKind == JsonValueKind.String
                                            ? new Uri(gProp.GetString()!)
                                            : null;
                                        startupTcs.TrySetResult((httpUrl, grpcUrl));
                                    }
                                    else
                                    {
                                        startupTcs.TrySetException(new InvalidOperationException($"Crawler.Host startup failed: {stdoutBuf}"));
                                    }
                                }
                                catch (Exception ex)
                                {
                                    startupTcs.TrySetException(new InvalidOperationException($"Failed parsing Crawler.Host startup JSON: {stdoutBuf}", ex));
                                }
                            }
                        }
                    }
                }

                if (!startupTcs.Task.IsCompleted)
                {
                    string errText;
                    lock (stderrBuf)
                    {
                        errText = stderrBuf.ToString();
                    }

                    startupTcs.TrySetException(new InvalidOperationException(
                        $"Crawler.Host exited prematurely (exitCode={(proc.HasExited ? proc.ExitCode : -1)}). stdout={stdoutBuf} stderr={errText}"));
                }
            });

            try
            {
                using var timeoutCts = new CancellationTokenSource(TimeSpan.FromSeconds(30));
                var (httpUri, grpcUri) = await startupTcs.Task.WaitAsync(timeoutCts.Token).ConfigureAwait(false);
                return new OutOfProcessHostHandle(proc, httpUri, grpcUri, stdoutDrain, stderrDrain, stderrBuf);
            }
            catch
            {
                TryKill(proc);
                proc.Dispose();
                throw;
            }
        }

        public async ValueTask DisposeAsync()
        {
            TryKill(_process);
            try
            {
                await Task.WhenAll(_stdoutDrainTask, _stderrDrainTask).WaitAsync(TimeSpan.FromSeconds(5)).ConfigureAwait(false);
            }
            catch
            {
                // Ignore drain timeout after kill.
            }

            _process.Dispose();
        }

        private static void TryKill(Process process)
        {
            try
            {
                if (!process.HasExited)
                {
                    process.Kill(entireProcessTree: true);
                    process.WaitForExit(3000);
                }
            }
            catch
            {
                // Ignore already exited.
            }
        }
    }
}
