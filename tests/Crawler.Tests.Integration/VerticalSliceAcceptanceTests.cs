using System.Buffers;
using System.Collections.Concurrent;
using System.Globalization;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using Crawler.Abstractions.Execution;
using Crawler.Abstractions.Identifiers;
using Crawler.Abstractions.Observability;
using Crawler.Abstractions.Ports;
using Crawler.Abstractions.Resources;
using Crawler.Abstractions.StateMachines;
using Crawler.Benchmarks.WorkloadServer;
using Crawler.Generated.Crawler_Tests_Integration;
using Crawler.Hosting.Composition;
using Crawler.Hosting.Logging;
using Crawler.Runtime.Execution;
using Crawler.Runtime.Observability;
using Crawler.Sdk.Attributes;
using Crawler.Sdk.Context;
using Crawler.Sdk.Http;
using Crawler.Sdk.Serialization;
using Crawler.Sdk.Spiders;
using Crawler.Transport.Http;
using Microsoft.Extensions.DependencyInjection;
using Serilog.Core;
using Serilog.Events;
using Xunit;

namespace Crawler.Tests.Integration;

public sealed record AcceptanceFlowInput(string Sku, string Scope, long DownloadSizeBytes = 65536);

public sealed record AcceptanceDownloadInput(string Sku, string FileToken, long SizeBytes, string? GateKey = null);

public sealed record AcceptanceOfflineInput(string Sku, decimal RawPrice);

public sealed record AcceptanceFlakyInput(string FlakyKey, string Secret);

public sealed record AcceptanceSessionEchoInput(string ExpectedTenant);

public sealed record AcceptanceD11Input(string Mode, int Index, string FlakyKey);

public sealed record AcceptanceSessionDto(string SessionId, string SigningSecret, DateTimeOffset ExpiresAtUtc);

public sealed record AcceptanceSignedADto(bool Ok, string Endpoint, string Nonce, string NextPath);

public sealed record AcceptanceSignedBDto(string Sku, decimal Price, string FileToken, string DownloadPath);

public sealed record AcceptanceQuoteResult(string Sku, decimal Price, string FileToken);

public sealed record AcceptanceDownloadResult(string Sku, string FileToken, long ByteLength, string Sha256Hex);

public sealed record AcceptanceEchoDto(
    string Method,
    string Path,
    string Query,
    IReadOnlyDictionary<string, string> Headers,
    IReadOnlyDictionary<string, string> Cookies);

public sealed record AcceptanceCatalogSummary(int Id, string Sku, decimal Price);

/// <summary>
/// Thread-safe test synchronization gate used solely by D03 integration tests to prove Task B's Result is delivered
/// independently BEFORE ChildTask C completes.
/// </summary>
internal static class AcceptanceTestGates
{
    private static readonly ConcurrentDictionary<string, TaskCompletionSource> Gates = new(StringComparer.Ordinal);
    private static readonly ConcurrentDictionary<string, TaskCompletionSource> Entered = new(StringComparer.Ordinal);

    public static (TaskCompletionSource Gate, TaskCompletionSource EnteredSignal) Register(string key)
    {
        var gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        Gates[key] = gate;
        Entered[key] = entered;
        return (gate, entered);
    }

    public static async ValueTask WaitIfRegisteredAsync(string? key, CancellationToken ct)
    {
        if (string.IsNullOrWhiteSpace(key))
        {
            return;
        }

        if (Entered.TryGetValue(key, out var entered))
        {
            entered.TrySetResult();
        }

        if (Gates.TryGetValue(key, out var gate))
        {
            await gate.Task.WaitAsync(ct).ConfigureAwait(false);
        }
    }

    public static void Remove(string key)
    {
        Gates.TryRemove(key, out _);
        Entered.TryRemove(key, out _);
    }
}

/// <summary>
/// Real compile-time generated Spider compiled directly by <c>Crawler.Generators</c> into <c>Crawler.Tests.Integration</c>.
/// Implements D02, D03, D04, and D11 acceptance flows using ordinary C# signing with ZERO business Middleware.
/// </summary>
[Spider("integration.acceptance", Version = "1.0.0", Capabilities = ["http", "assets"])]
public sealed class AcceptanceVerticalSliceSpider : Spider
{
    public const string SourceId = "workload-integration";

    [SpiderOperation("d02.three-sign-flow", SchemaVersion = 1, IsPublic = true, Idempotency = IdempotencyClass.SafeIdempotent)]
    public async ValueTask ExecuteThreeSignFlowAsync(AcceptanceFlowInput input, CrawlContext ctx, CancellationToken ct)
    {
        // Step 0: Acquire tenant-isolated session (Set-Cookie sid stored per Tenant/Source/Session).
        var sessionDto = await ctx.Http.SendJsonAsync<AcceptanceSessionDto>(
            Request.PostJson(
                SourceId,
                $"/api/auth/session?tenant={Uri.EscapeDataString(ctx.TenantId.Value)}",
                new { tenant = ctx.TenantId.Value },
                sessionId: ctx.Session.Id,
                idempotency: IdempotencyClass.SafeIdempotent),
            ct: ct);

        ctx.Session.SetToken("signingSecret", sessionDto.SigningSecret);

        // Step A: GET /api/signed-a with ordinary-C# post-admission Signature A.
        var targetA = RequestTarget.ForSource(SourceId, "/api/signed-a", ctx.Session.Id, method: "GET");
        var respA = await ctx.Http.SendJsonAsync<AcceptanceSignedADto>(
            targetA,
            req => SignA(req, sessionDto.SigningSecret),
            ct: ct);

        if (!respA.Ok)
        {
            throw new InvalidOperationException("Signed-A verification failed.");
        }

        // Step B: POST /api/signed-b with independent ordinary-C# Signature B (X-Custom-B present, X-Sig-A absent).
        var targetB = RequestTarget.ForSource(SourceId, respA.NextPath, ctx.Session.Id, method: "POST");
        var respB = await ctx.Http.SendJsonAsync<AcceptanceSignedBDto>(
            targetB,
            req =>
            {
                req.WithJsonBody(new { sku = input.Sku });
                SignB(req, input.Scope);
            },
            ct: ct);

        // Simultaneously emit Result AND spawn ChildTask C!
        await ctx.EmitResultAsync(
            new AcceptanceQuoteResult(respB.Sku, respB.Price, respB.FileToken),
            resultKey: $"quote:{respB.Sku}",
            businessKey: respB.Sku,
            ct: ct);

        var gateKey = ctx.BusinessKey is not null && ctx.BusinessKey.StartsWith("gate:", StringComparison.Ordinal)
            ? ctx.BusinessKey
            : null;

        await ctx.EmitTaskAsync(
            TaskSpecs.Operation(
                "d02.download-c",
                new AcceptanceDownloadInput(respB.Sku, respB.FileToken, input.DownloadSizeBytes, gateKey),
                businessKey: respB.Sku,
                sourceId: SourceId,
                sessionId: ctx.Session.Id),
            ct: ct);
    }

    [SpiderOperation("d02.download-c", SchemaVersion = 1, IsPublic = false, Idempotency = IdempotencyClass.SafeIdempotent)]
    public async ValueTask<AcceptanceDownloadResult> DownloadSignedCAsync(
        AcceptanceDownloadInput input,
        CrawlContext ctx,
        CancellationToken ct)
    {
        await AcceptanceTestGates.WaitIfRegisteredAsync(input.GateKey, ct);

        // WP04B-15: Read signing secret from isolated SessionContext (never persisted in durable TaskSpec input!).
        var signingSecret = ctx.Session.GetToken("signingSecret")
            ?? throw new InvalidOperationException("Missing signingSecret in isolated session context.");

        var targetC = RequestTarget.ForSource(
            SourceId,
            $"/api/signed-c/download?size={input.SizeBytes}&seed=11&noRange=true",
            ctx.Session.Id,
            method: "POST",
            expectedResponseMode: ResponseMode.Stream);

        await using var response = await ctx.Http.SendAsync(
            targetC,
            req =>
            {
                req.WithJsonBody(new { fileToken = input.FileToken, sku = input.Sku });
                req.WithIdempotency(IdempotencyClass.SafeIdempotent);
                SignC(req, signingSecret, input.FileToken);
            },
            ct: ct);

        if (!response.IsSuccessStatusCode)
        {
            throw new InvalidOperationException($"Signed-C download failed with HTTP {response.StatusCode}.");
        }

        var expectedSha = response.Metadata.TryGetHeader("X-Content-Sha256")
            ?? throw new InvalidOperationException("Missing X-Content-Sha256 header.");

        var (byteLen, actualSha) = await ComputeResponseSha256Async(response, ct);
        if (!string.Equals(expectedSha, actualSha, StringComparison.OrdinalIgnoreCase))
        {
            throw new InvalidOperationException($"SHA-256 mismatch: expected={expectedSha}, actual={actualSha}.");
        }

        return new AcceptanceDownloadResult(input.Sku, input.FileToken, byteLen, actualSha);
    }

    [SpiderOperation("d04.signed-a-only", SchemaVersion = 1, IsPublic = false, Idempotency = IdempotencyClass.SafeIdempotent)]
    public async ValueTask<AcceptanceSignedADto> ExecuteSignedAOnlyAsync(string secret, CrawlContext ctx, CancellationToken ct)
    {
        var target = RequestTarget.ForSource(SourceId, "/api/signed-a", ctx.Session.Id, method: "GET");
        return await ctx.Http.SendJsonAsync<AcceptanceSignedADto>(
            target,
            req =>
            {
                req.WithRetryPolicy(RetryPolicy.None);
                SignA(req, secret);
            },
            ct: ct);
    }

    [SpiderOperation("d04.flaky-signed-retry", SchemaVersion = 1, IsPublic = false, Idempotency = IdempotencyClass.SafeIdempotent)]
    public async ValueTask<string> ExecuteFlakySignedRetryAsync(AcceptanceFlakyInput input, CrawlContext ctx, CancellationToken ct)
    {
        var target = RequestTarget.ForSource(
            SourceId,
            $"/api/flaky?key={Uri.EscapeDataString(input.FlakyKey)}&failCount=2&status=429&retryAfter=0",
            ctx.Session.Id,
            method: "GET");

        await using var resp = await ctx.Http.SendAsync(
            target,
            req =>
            {
                req.WithIdempotency(IdempotencyClass.SafeIdempotent);
                req.WithRetryPolicy(new RetryPolicy(
                    maxAttempts: 4,
                    baseDelay: TimeSpan.FromMilliseconds(10),
                    maxDelay: TimeSpan.FromMilliseconds(100),
                    useJitter: false,
                    respectRetryAfter: true));
                SignA(req, input.Secret);
            },
            ct: ct);

        if (!resp.IsSuccessStatusCode)
        {
            throw new InvalidOperationException($"Flaky endpoint returned HTTP {resp.StatusCode}.");
        }

        return await resp.ReadUtf8StringAsync(ct: ct);
    }

    [SpiderOperation("d02.session-echo", SchemaVersion = 1, IsPublic = false, Idempotency = IdempotencyClass.SafeIdempotent)]
    public async ValueTask<AcceptanceEchoDto> ExecuteSessionEchoAsync(
        AcceptanceSessionEchoInput input,
        CrawlContext ctx,
        CancellationToken ct)
    {
        _ = await ctx.Http.SendJsonAsync<AcceptanceSessionDto>(
            Request.PostJson(
                SourceId,
                $"/api/auth/session?tenant={Uri.EscapeDataString(input.ExpectedTenant)}",
                new { tenant = input.ExpectedTenant },
                sessionId: ctx.Session.Id,
                idempotency: IdempotencyClass.SafeIdempotent),
            ct: ct);

        return await ctx.Http.SendJsonAsync<AcceptanceEchoDto>(
            Request.Get(SourceId, "/api/echo-headers", sessionId: ctx.Session.Id),
            ct: ct);
    }

    [SpiderOperation("d03.offline-normalize", SchemaVersion = 1, IsPublic = false, Idempotency = IdempotencyClass.SafeIdempotent)]
    public ValueTask<AcceptanceCatalogSummary> NormalizeOfflineAsync(
        AcceptanceOfflineInput input,
        CrawlContext ctx,
        CancellationToken ct)
    {
        ct.ThrowIfCancellationRequested();
        return ValueTask.FromResult(new AcceptanceCatalogSummary(0, input.Sku.Trim().ToUpperInvariant(), Math.Round(input.RawPrice, 2)));
    }

    [SpiderOperation("d03.catalog-imperative", SchemaVersion = 1, IsPublic = false, Idempotency = IdempotencyClass.SafeIdempotent)]
    public async ValueTask CrawlCatalogImperativeAsync(int totalItems, CrawlContext ctx, CancellationToken ct)
    {
        string? cursor = "0";
        while (cursor is not null)
        {
            var page = await ctx.Http.SendJsonAsync<WorkloadCatalogPage>(
                Request.Get(SourceId, $"/api/catalog?cursor={Uri.EscapeDataString(cursor)}&pageSize=4&totalItems={totalItems}"),
                ct: ct);

            for (var i = 0; i < page.Items.Count; i++)
            {
                var item = page.Items[i];
                await ctx.EmitResultAsync(
                    new AcceptanceCatalogSummary(item.Id, item.Sku, item.Price),
                    resultKey: $"imp:{item.Sku}",
                    businessKey: item.Sku,
                    ct: ct);
            }

            cursor = page.NextCursor;
        }
    }

    [CrawlHandler("d03.catalog-declarative")]
    public async ValueTask CrawlCatalogDeclarativeAsync(CrawlResponse response, CrawlContext ctx, CancellationToken ct)
    {
        var page = await response.ReadJsonAsync<WorkloadCatalogPage>(ct: ct);
        for (var i = 0; i < page.Items.Count; i++)
        {
            var item = page.Items[i];
            await ctx.EmitResultAsync(
                new AcceptanceCatalogSummary(item.Id, item.Sku, item.Price),
                resultKey: $"dec:{item.Sku}",
                businessKey: item.Sku,
                ct: ct);
        }

        if (!string.IsNullOrWhiteSpace(page.NextCursor))
        {
            await ctx.EmitTaskAsync(
                TaskSpecs.Handler(
                    "d03.catalog-declarative",
                    Request.Get(SourceId, $"/api/catalog?cursor={Uri.EscapeDataString(page.NextCursor)}&pageSize=4&totalItems={page.TotalItems}"),
                    businessKey: $"cursor:{page.NextCursor}"),
                ct: ct);
        }
    }

    [SpiderOperation("d11.mixed", SchemaVersion = 1, IsPublic = false, Idempotency = IdempotencyClass.SafeIdempotent)]
    public async ValueTask<string> ExecuteD11MixedAsync(AcceptanceD11Input input, CrawlContext ctx, CancellationToken ct)
    {
        switch (input.Mode)
        {
            case "success":
            {
                var page = await ctx.Http.SendJsonAsync<WorkloadCatalogPage>(
                    Request.Get(SourceId, $"/api/catalog?cursor=0&pageSize=2&totalItems=4"),
                    ct: ct);
                return $"ok:{ctx.TenantId.Value}:{input.Index}:{page.Items.Count}";
            }

            case "retry":
            {
                var target = RequestTarget.ForSource(
                    SourceId,
                    $"/api/flaky?key={Uri.EscapeDataString(input.FlakyKey)}&failCount=1&status=429&retryAfter=0",
                    method: "GET");
                await using var resp = await ctx.Http.SendAsync(
                    target,
                    req =>
                    {
                        req.WithIdempotency(IdempotencyClass.SafeIdempotent);
                        req.WithRetryPolicy(new RetryPolicy(3, TimeSpan.FromMilliseconds(5), TimeSpan.FromMilliseconds(50), useJitter: false, respectRetryAfter: true));
                        SignA(req, "workload-default-signing-secret-v7");
                    },
                    ct: ct);
                if (!resp.IsSuccessStatusCode)
                {
                    throw new InvalidOperationException($"Retry failed: HTTP {resp.StatusCode}");
                }

                return $"retried:{ctx.TenantId.Value}:{input.Index}";
            }

            case "cancel":
                ct.ThrowIfCancellationRequested();
                throw new OperationCanceledException(ct);

            case "fail":
                throw new InvalidOperationException(
                    $"Synthetic failure for {ctx.TenantId.Value} with Authorization: Bearer super-secret-d11 and https://u:p@host/x?token=leak-d11");

            default:
                throw new ArgumentException($"Unknown mode '{input.Mode}'.");
        }
    }

    private static void SignA(RequestBuilder req, string secret)
    {
        var ts = DateTimeOffset.UtcNow.ToUnixTimeSeconds().ToString(CultureInfo.InvariantCulture);
        var nonce = Guid.NewGuid().ToString("N");
        var sigA = WorkloadGoldenData.ComputeSignatureA(secret, ts, nonce);

        req.SetHeader("X-Ts-A", ts);
        req.SetHeader("X-Nonce-A", nonce);
        req.SetHeader("X-Sig-A", sigA);
        req.MarkSignedHeaders("X-Ts-A", "X-Nonce-A", "X-Sig-A");
    }

    private static void SignB(RequestBuilder req, string scope)
    {
        var rawBody = req.GetCanonicalBodyBytes();
        var sigB = WorkloadGoldenData.ComputeSignatureB(scope, rawBody.Span);

        req.SetHeader("X-Custom-B", "independent-header-b");
        req.SetHeader("X-Scope-B", scope);
        req.SetHeader("X-Sig-B", sigB);
        req.MarkSignedHeaders("X-Custom-B", "X-Scope-B", "X-Sig-B");
    }

    private static void SignC(RequestBuilder req, string secret, string fileToken)
    {
        var rawBody = req.GetCanonicalBodyBytes();
        var sigC = WorkloadGoldenData.ComputeSignatureC(secret, fileToken, rawBody.Span);

        req.SetHeader("X-File-Token", fileToken);
        req.SetHeader("X-Sig-C", sigC);
        req.MarkSignedHeaders("X-File-Token", "X-Sig-C");
    }

    private static async ValueTask<(long ByteLength, string Sha256Hex)> ComputeResponseSha256Async(
        CrawlResponse response,
        CancellationToken ct)
    {
        using var hasher = IncrementalHash.CreateHash(HashAlgorithmName.SHA256);
        long total = 0;

        switch (response.Body)
        {
            case StreamingResponseBody streaming:
                var buf = ArrayPool<byte>.Shared.Rent(16384);
                try
                {
                    while (true)
                    {
                        var read = await streaming.Stream.ReadAsync(buf.AsMemory(0, buf.Length), ct).ConfigureAwait(false);
                        if (read == 0)
                        {
                            break;
                        }

                        hasher.AppendData(buf, 0, read);
                        total += read;
                    }
                }
                finally
                {
                    ArrayPool<byte>.Shared.Return(buf);
                }

                break;

            case BufferedResponseBody buffered:
                hasher.AppendData(buffered.Payload.Span);
                total = buffered.Length;
                break;

            default:
                throw new InvalidOperationException($"Unsupported response body kind '{response.Body.Kind}'.");
        }

        return (total, Convert.ToHexStringLower(hasher.GetHashAndReset()));
    }
}

public sealed class VerticalSliceAcceptanceTests
{
    private static readonly SpiderId AcceptanceSpiderId = new("integration.acceptance");

    [Fact]
    public async Task D02_D04_ThreeDistinctOrdinaryCSharpSignatures_DelayedAdmission_FlakyRetry_SessionIsolation_AndStreamCancelPermitRelease()
    {
        // Tight 1-second freshness window on /api/signed-a to prove post-admission signing survives >1s queue wait!
        await using var server = await WorkloadServerApp.StartAsync(new WorkloadServerOptions
        {
            SignatureFreshnessWindowSeconds = 1,
            SuppressConsoleLogging = true,
        });

        var resultSink = new RecordingResultSink();
        var capturedLogs = new ConcurrentQueue<LogEvent>();
        var services = BuildServices(
            server,
            resultSink,
            capturedLogs,
            initialPolicies:
            [
                new ResourcePolicy(ResourceScopeKind.Source, AcceptanceVerticalSliceSpider.SourceId, ResourceKind.RequestConcurrency, limit: 4),
                new ResourcePolicy(ResourceScopeKind.Source, AcceptanceVerticalSliceSpider.SourceId, ResourceKind.RequestRate, limit: 200, burstCapacity: 50, windowSeconds: 1),
            ]);

        await using var provider = services.BuildServiceProvider();
        var engine = provider.GetRequiredService<TaskExecutionEngine>();
        var requestExecutor = provider.GetRequiredService<IRequestExecutor>();
        var governor = (LocalBaselineResourceGovernor)provider.GetRequiredService<IResourceGovernor>();
        var metrics = provider.GetRequiredService<RuntimeMetrics>();
        var versionHash = GeneratedSpiderRegistry.PackageSchemaHash;

        // 1. Three distinct ordinary-C# signatures (SignA GET -> SignB POST JSON -> Result + ChildTask C SignC POST stream + SHA-256).
        var run1 = await engine.ExecuteRunAsync(
            new RunExecutionRequest(
                new RunId("run-d02-d04"),
                new TenantId("tenant-d02"),
                new SolutionId("sol-d02"),
                AcceptanceSpiderId,
                versionHash,
                MaxTaskConcurrency: 2),
            [
                TaskSpecs.Operation(
                    "d02.three-sign-flow",
                    new AcceptanceFlowInput("SKU-D04-01", "scope-d04", DownloadSizeBytes: 98304),
                    businessKey: "SKU-D04-01",
                    sourceId: AcceptanceVerticalSliceSpider.SourceId,
                    sessionId: new SessionId("sess-d04-1")),
            ]);

        Assert.Equal(RunState.Succeeded, run1.FinalState);
        Assert.Equal(2, run1.SucceededTasks);
        Assert.Equal(2, resultSink.Results.Count);

        var quoteResult = resultSink.DeserializeSingle<AcceptanceQuoteResult>("quote:SKU-D04-01");
        Assert.Equal("SKU-D04-01", quoteResult.Sku);
        Assert.Equal(42.50m, quoteResult.Price);

        var downloadResult = resultSink.DeserializeAll<AcceptanceDownloadResult>().Single();
        Assert.Equal(98304, downloadResult.ByteLength);
        var goldenSha = WorkloadGoldenData.ComputeDeterministicSha256Hex(seed: 11, quoteResult.FileToken, 98304);
        Assert.Equal(goldenSha, downloadResult.Sha256Hex);

        // Verify independent headers on live server captures!
        var capA = server.Telemetry.GetCapturesForPath("/api/signed-a");
        Assert.Single(capA);
        Assert.True(capA[0].Headers.ContainsKey("X-Sig-A"));
        Assert.False(capA[0].Headers.ContainsKey("X-Sig-B"));
        Assert.False(capA[0].Headers.ContainsKey("X-Custom-B"));

        var capB = server.Telemetry.GetCapturesForPath("/api/signed-b");
        Assert.Single(capB);
        Assert.True(capB[0].Headers.ContainsKey("X-Custom-B"));
        Assert.True(capB[0].Headers.ContainsKey("X-Sig-B"));
        Assert.False(capB[0].Headers.ContainsKey("X-Sig-A"));

        var capC = server.Telemetry.GetCapturesForPath("/api/signed-c/download");
        Assert.Single(capC);
        Assert.True(capC[0].Headers.ContainsKey("X-Sig-C"));
        Assert.False(capC[0].Headers.ContainsKey("X-Sig-A"));
        Assert.False(capC[0].Headers.ContainsKey("X-Sig-B"));

        // 2. Delayed queue admission with 1s signature TTL: occupy concurrency=1 for 1.4s while Signed-A waits in queue!
        await governor.ApplyPolicyAsync(new ResourcePolicy(
            ResourceScopeKind.Source,
            AcceptanceVerticalSliceSpider.SourceId,
            ResourceKind.RequestConcurrency,
            limit: 1,
            revision: PolicyRevision.Zero.Next()));

        var holdScope = new ResourceScopeVector(sourceId: AcceptanceVerticalSliceSpider.SourceId);
        var blockerPermit = await governor.AcquireAsync(new ResourceReservationRequest(holdScope, ResourceKind.RequestConcurrency));

        var delayedSignedATask = engine.ExecuteTaskAttemptAsync(new TaskDispatchContext(
            new RunId("run-delayed-admission"),
            new GlobalTaskId(200),
            AttemptEpoch.Initial,
            new TenantId("tenant-d02"),
            new SolutionId("sol-d02"),
            AcceptanceSpiderId,
            versionHash,
            TaskSpecs.Operation<string>(
                "d04.signed-a-only",
                server.Options.DefaultSigningSecret,
                sourceId: AcceptanceVerticalSliceSpider.SourceId)));

        // Wait 1.4s (> 1s freshness window) BEFORE releasing admission permit!
        await Task.Delay(1400);
        Assert.False(delayedSignedATask.IsCompleted);
        await blockerPermit.DisposeAsync();

        var delayedOutcome = await delayedSignedATask;
        Assert.Equal(TaskOutcomeKind.Succeeded, delayedOutcome.OutcomeKind);

        // 3. Flaky 429 retry rebuilds fresh signature & nonce post-admission on every retry!
        var flakyOutcome = await engine.ExecuteTaskAttemptAsync(new TaskDispatchContext(
            new RunId("run-flaky-retry"),
            new GlobalTaskId(201),
            AttemptEpoch.Initial,
            new TenantId("tenant-d02"),
            new SolutionId("sol-d02"),
            AcceptanceSpiderId,
            versionHash,
            TaskSpecs.Operation(
                "d04.flaky-signed-retry",
                new AcceptanceFlakyInput("flaky-d04-key", server.Options.DefaultSigningSecret),
                sourceId: AcceptanceVerticalSliceSpider.SourceId)));

        Assert.Equal(TaskOutcomeKind.Succeeded, flakyOutcome.OutcomeKind);
        var flakyCaptures = server.Telemetry.GetCapturesForPath("/api/flaky");
        Assert.Equal(3, flakyCaptures.Count); // 2 x 429 + 1 x 200
        var distinctNonces = flakyCaptures.Select(static c => c.Headers["X-Nonce-A"][0]).Distinct(StringComparer.Ordinal).ToList();
        var distinctSigs = flakyCaptures.Select(static c => c.Headers["X-Sig-A"][0]).Distinct(StringComparer.Ordinal).ToList();
        Assert.Equal(3, distinctNonces.Count);
        Assert.Equal(3, distinctSigs.Count);

        // 4. Cross-tenant Cookie/Session isolation through shared StandardHttpTransport & same SessionId name!
        await governor.ApplyPolicyAsync(new ResourcePolicy(
            ResourceScopeKind.Source,
            AcceptanceVerticalSliceSpider.SourceId,
            ResourceKind.RequestConcurrency,
            limit: 4,
            revision: new PolicyRevision(2)));

        var sharedSessionName = new SessionId("shared-session-id");
        var tenantATask = engine.ExecuteTaskAttemptAsync(new TaskDispatchContext(
            new RunId("run-iso-a"),
            new GlobalTaskId(301),
            AttemptEpoch.Initial,
            new TenantId("tenant-alpha"),
            new SolutionId("sol-iso"),
            AcceptanceSpiderId,
            versionHash,
            TaskSpecs.Operation("d02.session-echo", new AcceptanceSessionEchoInput("tenant-alpha"), sourceId: AcceptanceVerticalSliceSpider.SourceId, sessionId: sharedSessionName)));

        var tenantBTask = engine.ExecuteTaskAttemptAsync(new TaskDispatchContext(
            new RunId("run-iso-b"),
            new GlobalTaskId(302),
            AttemptEpoch.Initial,
            new TenantId("tenant-beta"),
            new SolutionId("sol-iso"),
            AcceptanceSpiderId,
            versionHash,
            TaskSpecs.Operation("d02.session-echo", new AcceptanceSessionEchoInput("tenant-beta"), sourceId: AcceptanceVerticalSliceSpider.SourceId, sessionId: sharedSessionName)));

        var isoOutcomes = await Task.WhenAll(tenantATask.AsTask(), tenantBTask.AsTask());
        Assert.All(isoOutcomes, static o => Assert.Equal(TaskOutcomeKind.Succeeded, o.OutcomeKind));

        var echoA = SpiderJsonSerializer.Deserialize<AcceptanceEchoDto>(isoOutcomes[0].Effects.Results[0].PayloadUtf8);
        var echoB = SpiderJsonSerializer.Deserialize<AcceptanceEchoDto>(isoOutcomes[1].Effects.Results[0].PayloadUtf8);
        Assert.True(echoA.Cookies.TryGetValue("sid", out var sidA));
        Assert.True(echoB.Cookies.TryGetValue("sid", out var sidB));
        Assert.StartsWith("tenant-alpha-", sidA, StringComparison.Ordinal);
        Assert.StartsWith("tenant-beta-", sidB, StringComparison.Ordinal);
        Assert.NotEqual(sidA, sidB);

        // 5. Cancellation mid-streaming (/api/slow-stream) releases HTTP concurrency permit cleanly!
        await governor.ApplyPolicyAsync(new ResourcePolicy(
            ResourceScopeKind.Source,
            AcceptanceVerticalSliceSpider.SourceId,
            ResourceKind.RequestConcurrency,
            limit: 1,
            revision: new PolicyRevision(3)));

        using var cancelCts = new CancellationTokenSource();
        var streamReqCtx = new RequestExecutionContext(
            new RunId("run-cancel-stream"),
            new GlobalTaskId(401),
            AttemptEpoch.Initial,
            new TenantId("tenant-cancel"),
            new SolutionId("sol-cancel"),
            AcceptanceSpiderId,
            versionHash);

        await using (var slowResp = await requestExecutor.ExecuteAsync(
                         Request.Get(AcceptanceVerticalSliceSpider.SourceId, "/api/slow-stream?chunks=30&chunkBytes=4096&delayMs=40", responseMode: ResponseMode.Stream),
                         streamReqCtx,
                         cancelCts.Token))
        {
            Assert.Equal(1, governor.CurrentActiveConcurrencyPermits);
            var streamBody = Assert.IsType<StreamingResponseBody>(slowResp.Body);
            var firstChunk = new byte[4096];
            var read = await streamBody.Stream.ReadAsync(firstChunk, cancelCts.Token);
            Assert.True(read > 0);

            await cancelCts.CancelAsync();
            await Assert.ThrowsAnyAsync<OperationCanceledException>(async () =>
            {
                while (await streamBody.Stream.ReadAsync(firstChunk, cancelCts.Token) > 0)
                {
                }
            });
        }

        // Concurrency permit MUST be released immediately so another request on concurrency=1 succeeds cleanly!
        Assert.Equal(0, governor.CurrentActiveConcurrencyPermits);
        await using (var followUpResp = await requestExecutor.ExecuteAsync(
                         Request.Get(AcceptanceVerticalSliceSpider.SourceId, "/api/echo-headers"),
                         streamReqCtx))
        {
            Assert.Equal(200, followUpResp.StatusCode);
        }

        Assert.Equal(0, governor.CurrentActiveConcurrencyPermits);

        // 6. Physical server request count matches framework Request meter 1:1!
        Assert.Equal(server.Telemetry.TotalPhysicalRequests, metrics.TotalRequestsCompleted);
    }

    [Fact]
    public async Task D02_D04_RedirectHops_MeteredIndependentlyPerPhysicalHop_StripSensitiveHeaders_AndPreserveSignedNonRedirect()
    {
        await using var server = await WorkloadServerApp.StartAsync(new WorkloadServerOptions
        {
            SuppressConsoleLogging = true,
        });

        var resultSink = new RecordingResultSink();
        var services = BuildServices(
            server,
            resultSink,
            new ConcurrentQueue<LogEvent>(),
            initialPolicies:
            [
                new ResourcePolicy(ResourceScopeKind.Source, AcceptanceVerticalSliceSpider.SourceId, ResourceKind.RequestConcurrency, limit: 2),
                new ResourcePolicy(ResourceScopeKind.Source, AcceptanceVerticalSliceSpider.SourceId, ResourceKind.RequestRate, limit: 100, burstCapacity: 20, windowSeconds: 1),
            ]);

        await using var provider = services.BuildServiceProvider();
        var requestExecutor = provider.GetRequiredService<IRequestExecutor>();
        var governor = (LocalBaselineResourceGovernor)provider.GetRequiredService<IResourceGovernor>();
        var metrics = provider.GetRequiredService<RuntimeMetrics>();

        var reqCtx = new RequestExecutionContext(
            new RunId("run-redirect-meter"),
            new GlobalTaskId(900),
            AttemptEpoch.Initial,
            new TenantId("tenant-redir"),
            new SolutionId("sol-redir"),
            AcceptanceSpiderId,
            GeneratedSpiderRegistry.PackageSchemaHash);

        // 1. Unsigned GET /api/redirect/safe (302 -> /api/echo-headers):
        // MUST execute 2 physical hops, consume 2 rate tokens, emit 2 Request boundaries, and strip Authorization!
        var redirectSpec = Request.Get(
            AcceptanceVerticalSliceSpider.SourceId,
            "/api/redirect/safe",
            headers: [new("Authorization", "Bearer must-strip-on-redirect"), new("X-Safe-Trace", "keep-me")]);

        await using (var resp = await requestExecutor.ExecuteAsync(redirectSpec, reqCtx))
        {
            Assert.Equal(200, resp.StatusCode);
            Assert.EndsWith("/api/echo-headers", resp.FinalUri.AbsolutePath, StringComparison.Ordinal);
            var echo = await resp.ReadJsonAsync<AcceptanceEchoDto>();
            Assert.False(echo.Headers.ContainsKey("Authorization"));
            Assert.Equal("keep-me", echo.Headers["X-Safe-Trace"]);
        }

        Assert.Equal(2, server.Telemetry.TotalPhysicalRequests);
        Assert.Equal(2, metrics.TotalRequestsCompleted);
        Assert.Equal(2, governor.TotalRateTokensConsumed);
        Assert.Equal(0, governor.CurrentActiveConcurrencyPermits);

        // 2. Signed request to /api/redirect/safe MUST NOT auto-redirect (returns 302 directly, +1 physical request only)!
        var signedTarget = RequestTarget.ForSource(AcceptanceVerticalSliceSpider.SourceId, "/api/redirect/safe", method: "GET");
        await using (var signedResp = await requestExecutor.ExecuteAsync(
                         signedTarget,
                         () =>
                         {
                             var b = new RequestBuilder(signedTarget);
                             b.SetHeader("X-Sig-A", "signed-hop-token");
                             b.MarkSignedHeaders("X-Sig-A");
                             return b.BuildPreparedRequest();
                         },
                         reqCtx))
        {
            Assert.Equal(302, signedResp.StatusCode);
        }

        Assert.Equal(3, server.Telemetry.TotalPhysicalRequests);
        Assert.Equal(3, metrics.TotalRequestsCompleted);
        Assert.Equal(3, governor.TotalRateTokensConsumed);
        Assert.Equal(0, governor.CurrentActiveConcurrencyPermits);

        // 3. Redirect to cloud metadata (/api/redirect/ssrf) blocked by SSRF validator on hop 2 with zero permit leaks!
        var ssrfEx = await Assert.ThrowsAsync<HttpTransportException>(async () =>
            await requestExecutor.ExecuteAsync(
                Request.Get(AcceptanceVerticalSliceSpider.SourceId, "/api/redirect/ssrf"),
                reqCtx));
        Assert.Equal(ErrorCategory.SsrfBlocked, ssrfEx.Category);
        Assert.Equal(0, governor.CurrentActiveConcurrencyPermits);
        Assert.Equal(4, server.Telemetry.TotalPhysicalRequests); // hop 1 reached /api/redirect/ssrf; hop 2 blocked before socket!
        Assert.Equal(5, metrics.TotalRequestsCompleted);         // hop 1 redirect + hop 2 blocked boundary
        Assert.Equal(5, governor.TotalRateTokensConsumed);
    }

    [Fact]
    public async Task D03_NonlinearResultDeliveryBeforeChildCompletes_OfflineZeroHttp_AndImperativeDeclarativeEquivalence()
    {
        await using var server = await WorkloadServerApp.StartAsync(new WorkloadServerOptions
        {
            SuppressConsoleLogging = true,
        });

        var resultSink = new RecordingResultSink();
        var services = BuildServices(server, resultSink, new ConcurrentQueue<LogEvent>());
        await using var provider = services.BuildServiceProvider();

        var engine = provider.GetRequiredService<TaskExecutionEngine>();
        var versionHash = GeneratedSpiderRegistry.PackageSchemaHash;

        // 1. Nonlinear A -> B (Result + ChildTask C) -> C: prove B's Result arrives BEFORE C finishes!
        var gateKey = $"gate:{Guid.NewGuid():N}";
        var (downloadGate, childEntered) = AcceptanceTestGates.Register(gateKey);
        try
        {
            var runTask = engine.ExecuteRunAsync(
                new RunExecutionRequest(
                    new RunId("run-d03-nonlinear"),
                    new TenantId("tenant-d03"),
                    new SolutionId("sol-d03"),
                    AcceptanceSpiderId,
                    versionHash,
                    MaxTaskConcurrency: 2),
                [
                    TaskSpecs.Operation(
                        "d02.three-sign-flow",
                        new AcceptanceFlowInput("SKU-D03-NONLINEAR", "d03-scope", DownloadSizeBytes: 32768),
                        businessKey: gateKey,
                        sourceId: AcceptanceVerticalSliceSpider.SourceId,
                        sessionId: new SessionId("sess-d03")),
                ]).AsTask();

            // Wait until ChildTask C has started and is blocked at downloadGate.
            await childEntered.Task.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.False(runTask.IsCompleted);

            // Assert B's Result is ALREADY delivered to IResultSink while C is still blocked!
            Assert.Contains(resultSink.Results, static r => r.ResultKey == "quote:SKU-D03-NONLINEAR");
            Assert.Empty(resultSink.DeserializeAll<AcceptanceDownloadResult>());

            // Unblock C and verify C completes and delivers verified SHA-256 download result.
            downloadGate.SetResult();
            var nonlinearSummary = await runTask.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.Equal(RunState.Succeeded, nonlinearSummary.FinalState);
            Assert.Equal(2, nonlinearSummary.SucceededTasks);
            Assert.Single(resultSink.DeserializeAll<AcceptanceDownloadResult>());
        }
        finally
        {
            AcceptanceTestGates.Remove(gateKey);
        }

        // 2. OfflineCompute task D executes on the SAME engine with EXACTLY ZERO HTTP requests!
        var physicalBeforeOffline = server.Telemetry.TotalPhysicalRequests;
        var offlineSummary = await engine.ExecuteRunAsync(
            new RunExecutionRequest(
                new RunId("run-d03-offline"),
                new TenantId("tenant-d03"),
                new SolutionId("sol-d03"),
                AcceptanceSpiderId,
                versionHash),
            [
                TaskSpecs.Offline("d03.offline-normalize", new AcceptanceOfflineInput("  sku-off-7  ", 19.995m), businessKey: "SKU-OFF-7"),
            ]);

        Assert.Equal(RunState.Succeeded, offlineSummary.FinalState);
        Assert.Equal(physicalBeforeOffline, server.Telemetry.TotalPhysicalRequests);
        var offlineResult = SpiderJsonSerializer.Deserialize<AcceptanceCatalogSummary>(offlineSummary.Tasks[0].Outcome.Effects.Results[0].PayloadUtf8);
        Assert.Equal("SKU-OFF-7", offlineResult.Sku);
        Assert.Equal(20.00m, offlineResult.Price);

        // 3. Imperative vs Declarative mode produce identical golden output on /api/catalog (12 items, 3 pages)!
        var impSink = new RecordingResultSink();
        var decSink = new RecordingResultSink();

        await using (var impProvider = BuildServices(server, impSink, new ConcurrentQueue<LogEvent>()).BuildServiceProvider())
        {
            var impEngine = impProvider.GetRequiredService<TaskExecutionEngine>();
            var impRun = await impEngine.ExecuteRunAsync(
                new RunExecutionRequest(new RunId("run-d03-imp"), new TenantId("tenant-d03"), new SolutionId("sol-d03"), AcceptanceSpiderId, versionHash),
                [TaskSpecs.Operation("d03.catalog-imperative", 12, sourceId: AcceptanceVerticalSliceSpider.SourceId)]);
            Assert.Equal(RunState.Succeeded, impRun.FinalState);
        }

        await using (var decProvider = BuildServices(server, decSink, new ConcurrentQueue<LogEvent>()).BuildServiceProvider())
        {
            var decEngine = decProvider.GetRequiredService<TaskExecutionEngine>();
            var decRun = await decEngine.ExecuteRunAsync(
                new RunExecutionRequest(new RunId("run-d03-dec"), new TenantId("tenant-d03"), new SolutionId("sol-d03"), AcceptanceSpiderId, versionHash, MaxTaskConcurrency: 2),
                [
                    TaskSpecs.Handler(
                        "d03.catalog-declarative",
                        Request.Get(AcceptanceVerticalSliceSpider.SourceId, "/api/catalog?cursor=0&pageSize=4&totalItems=12")),
                ]);
            Assert.Equal(RunState.Succeeded, decRun.FinalState);
        }

        var expectedGolden = WorkloadGoldenData.GetExpectedCatalog(12)
            .Select(static c => new AcceptanceCatalogSummary(c.Id, c.Sku, c.Price))
            .OrderBy(static c => c.Id)
            .ToArray();

        var impActual = impSink.DeserializeAll<AcceptanceCatalogSummary>().OrderBy(static c => c.Id).ToArray();
        var decActual = decSink.DeserializeAll<AcceptanceCatalogSummary>().OrderBy(static c => c.Id).ToArray();

        Assert.Equal(expectedGolden, impActual);
        Assert.Equal(expectedGolden, decActual);
    }

    [Fact]
    public async Task D11_100ConcurrentMultiTenantSpiders_IdentityIsolation_ThrowingObserverEquivalence_AndBoundedSlowSink()
    {
        await using var server = await WorkloadServerApp.StartAsync(new WorkloadServerOptions
        {
            SuppressConsoleLogging = true,
        });

        // Execute 100 concurrent multi-tenant executions TWICE:
        // (A) Observability ON + throwing IExecutionObserver + slow bounded Serilog sink (MaxBufferedBytes=8192)
        // (B) Observability OFF (clean control baseline)
        var runOn = await ExecuteD11CohortAsync(server, enableObservability: true, cohortPrefix: "obs-on");
        var runOff = await ExecuteD11CohortAsync(server, enableObservability: false, cohortPrefix: "obs-off");

        // 1. Business outcome equivalence between Observer ON (throwing + slow sink) and Observer OFF!
        Assert.Equal(100, runOn.TotalExecutions);
        Assert.Equal(runOff.TotalExecutions, runOn.TotalExecutions);
        Assert.Equal(runOff.SucceededCount, runOn.SucceededCount);
        Assert.Equal(runOff.FailedCount, runOn.FailedCount);
        Assert.Equal(runOff.CancelledCount, runOn.CancelledCount);
        Assert.Equal(runOff.SortedResults, runOn.SortedResults);

        // 2. Admission equivalence: concurrency permits granted == released == 0 leaked on BOTH runs!
        Assert.Equal(0, runOn.ActivePermitsAfter);
        Assert.Equal(0, runOff.ActivePermitsAfter);
        Assert.Equal(runOff.TotalConcurrencyGranted, runOn.TotalConcurrencyGranted);
        Assert.Equal(runOff.TotalRateConsumed, runOn.TotalRateConsumed);

        // 3. Throwing observer faults were strictly isolated and counted!
        Assert.True(runOn.ObserverExceptionCount >= 200, $"Expected throwing observer faults to be counted, got {runOn.ObserverExceptionCount}.");
        Assert.Equal(0, runOff.ObserverExceptionCount);

        // 4. Zero tenant/run/task identity cross-contamination across 100 concurrent multi-tenant executions!
        Assert.NotEmpty(runOn.CapturedStarts);
        Assert.NotEmpty(runOn.CapturedCompletes);
        foreach (var snap in runOn.CapturedCompletes)
        {
            Assert.True(snap.TenantId is { IsValid: true });
            Assert.True(snap.RunId is { IsValid: true });
            // RunId format: "obs-on-t{tenantIdx}-{i}" MUST strictly match TenantId "tenant-{tenantIdx}"!
            var expectedRunPrefix = $"obs-on-t{snap.TenantId.Value.Value["tenant-".Length..]}-";
            Assert.StartsWith(expectedRunPrefix, snap.RunId.Value.Value, StringComparison.Ordinal);
        }

        // 5. Slow bounded Serilog sink respected MaxBufferedBytes and scrubbed ALL secrets!
        Assert.True(runOn.PeakBufferedLogBytes <= 8192, $"PeakBufferedLogBytes {runOn.PeakBufferedLogBytes} exceeded 8192 cap.");
        Assert.NotEmpty(runOn.CapturedLogEvents);

        foreach (var logEvent in runOn.CapturedLogEvents)
        {
            var rendered = logEvent.RenderMessage(CultureInfo.InvariantCulture);
            Assert.DoesNotContain("super-secret-d11", rendered, StringComparison.OrdinalIgnoreCase);
            Assert.DoesNotContain("leak-d11", rendered, StringComparison.OrdinalIgnoreCase);

            // Verify tenant_id and run_id properties on boundary logs NEVER cross-contaminate!
            if (logEvent.Properties.TryGetValue("tenant_id", out var tProp) &&
                logEvent.Properties.TryGetValue("run_id", out var rProp) &&
                tProp is ScalarValue { Value: string tStr } &&
                rProp is ScalarValue { Value: string rStr } &&
                tStr.StartsWith("tenant-", StringComparison.Ordinal) &&
                rStr.StartsWith("obs-on-t", StringComparison.Ordinal))
            {
                var expectedPrefix = $"obs-on-t{tStr["tenant-".Length..]}-";
                Assert.StartsWith(expectedPrefix, rStr, StringComparison.Ordinal);
            }
        }
    }

    private static async Task<D11CohortResult> ExecuteD11CohortAsync(
        WorkloadServerApp server,
        bool enableObservability,
        string cohortPrefix)
    {
        var resultSink = new RecordingResultSink();
        var capturedLogs = new ConcurrentQueue<LogEvent>();
        var capturedStarts = new ConcurrentQueue<ExecutionStartSnapshot>();
        var capturedCompletes = new ConcurrentQueue<ExecutionCompleteSnapshot>();

        var throwingObserver = new ConcurrentThrowingObserver(capturedStarts, capturedCompletes);
        var slowSink = new SlowCapturingSink(capturedLogs, delayMs: enableObservability ? 1 : 0);

        var services = new ServiceCollection();
        services.AddSingleton<IResultSink>(resultSink);
        services.AddCrawlerVerticalSlice(options =>
        {
            options.Logging = new CrawlerLoggingOptions
            {
                Provider = "Serilog",
                EnableConsole = false,
                MinimumLevel = LogEventLevel.Information,
                QueueCapacity = 32,
                MaxEventBytes = 1024,
                MaxBufferedBytes = 8192,
                FlushTimeoutMs = 2000,
                DropWarningIntervalMs = 500,
            };

            options.Observability = new RuntimeObservabilityOptions
            {
                EnableObservability = enableObservability,
                EnableDetailedLogging = enableObservability,
                EnableTracing = enableObservability,
                EnableMetrics = enableObservability,
                WorkerId = "worker-d11",
                WorkerIncarnation = 1,
                Role = "worker",
                PoolName = "d11",
                MaxObserverErrorWarningsPerMinute = 5,
            };

            options.HttpTransport = new HttpTransportOptions
            {
                SsrfPolicy = SsrfPolicy.ForLocalTestServer(server.Port),
            };

            options.RequestExecutor = new FixedRequestExecutorOptions
            {
                SourceBaseUris = new Dictionary<string, Uri>(StringComparer.Ordinal)
                {
                    [AcceptanceVerticalSliceSpider.SourceId] = server.BaseAddress,
                },
            };

            options.InitialResourcePolicies =
            [
                new ResourcePolicy(ResourceScopeKind.Global, "global", ResourceKind.RequestConcurrency, limit: 16),
                new ResourcePolicy(ResourceScopeKind.Source, AcceptanceVerticalSliceSpider.SourceId, ResourceKind.RequestRate, limit: 2000, burstCapacity: 500, windowSeconds: 1),
            ];

            options.AdditionalLogSink = slowSink;
            options.ExecutionObserver = throwingObserver;
            options.ConfigureSpiders = registry => GeneratedSpiderRegistry.Instance.Register(registry);
        });

        await using var provider = services.BuildServiceProvider();
        var engine = provider.GetRequiredService<TaskExecutionEngine>();
        var governor = (LocalBaselineResourceGovernor)provider.GetRequiredService<IResourceGovernor>();
        var observerDispatcher = provider.GetRequiredService<ExecutionObserverDispatcher>();
        var logBridge = provider.GetRequiredService<BoundedLogEventBridge>();
        var versionHash = GeneratedSpiderRegistry.PackageSchemaHash;

        var executionTasks = new Task<TaskExecutionOutcome>[100];
        for (var i = 0; i < 100; i++)
        {
            var idx = i;
            var tenantIdx = idx % 4;
            var tenantId = new TenantId($"tenant-{tenantIdx}");
            var runId = new RunId($"{cohortPrefix}-t{tenantIdx}-{idx}");
            var taskId = new GlobalTaskId(idx + 1);

            var mode = (idx % 5) switch
            {
                0 or 1 => "success",
                2 => "retry",
                3 => "cancel",
                _ => "fail",
            };

            var spec = TaskSpecs.Operation(
                "d11.mixed",
                new AcceptanceD11Input(mode, idx, $"{cohortPrefix}-flaky-{idx}"),
                sourceId: AcceptanceVerticalSliceSpider.SourceId);

            var dispatchCtx = new TaskDispatchContext(
                runId,
                taskId,
                AttemptEpoch.Initial,
                tenantId,
                new SolutionId($"sol-{tenantIdx}"),
                AcceptanceSpiderId,
                versionHash,
                spec);

            executionTasks[idx] = Task.Run(async () =>
            {
                using var cts = new CancellationTokenSource();
                if (mode == "cancel")
                {
                    await cts.CancelAsync();
                }

                return await engine.ExecuteTaskAttemptAsync(dispatchCtx, waitForPipelineDelivery: true, ct: cts.Token);
            });
        }

        var outcomes = await Task.WhenAll(executionTasks);

        // Flush bounded log bridge before reading captured logs.
        await logBridge.FlushAndStopAsync();

        var succeeded = outcomes.Count(static o => o.OutcomeKind == TaskOutcomeKind.Succeeded);
        var cancelled = outcomes.Count(static o => o.OutcomeKind == TaskOutcomeKind.Cancelled);
        var failed = outcomes.Length - succeeded - cancelled;

        var sortedResults = resultSink.Results
            .Select(static r => Encoding.UTF8.GetString(r.PayloadUtf8.Span))
            .OrderBy(static s => s, StringComparer.Ordinal)
            .ToArray();

        return new D11CohortResult(
            TotalExecutions: outcomes.Length,
            SucceededCount: succeeded,
            FailedCount: failed,
            CancelledCount: cancelled,
            SortedResults: sortedResults,
            TotalConcurrencyGranted: governor.TotalConcurrencyPermitsGranted,
            TotalRateConsumed: governor.TotalRateTokensConsumed,
            ActivePermitsAfter: governor.CurrentActiveConcurrencyPermits,
            ObserverExceptionCount: observerDispatcher.ObserverExceptionCount,
            PeakBufferedLogBytes: logBridge.PeakBufferedBytes,
            CapturedStarts: capturedStarts.ToArray(),
            CapturedCompletes: capturedCompletes.ToArray(),
            CapturedLogEvents: capturedLogs.ToArray());
    }

    private static IServiceCollection BuildServices(
        WorkloadServerApp server,
        RecordingResultSink resultSink,
        ConcurrentQueue<LogEvent> capturedLogs,
        IReadOnlyList<ResourcePolicy>? initialPolicies = null)
    {
        var services = new ServiceCollection();
        services.AddSingleton<IResultSink>(resultSink);
        services.AddCrawlerVerticalSlice(options =>
        {
            options.Logging = new CrawlerLoggingOptions
            {
                Provider = "Serilog",
                EnableConsole = false,
                MinimumLevel = LogEventLevel.Information,
                QueueCapacity = 2048,
                MaxEventBytes = 4096,
                MaxBufferedBytes = 4 * 1024 * 1024,
                FlushTimeoutMs = 2000,
            };

            options.Observability = new RuntimeObservabilityOptions
            {
                EnableObservability = true,
                EnableDetailedLogging = true,
                EnableTracing = true,
                EnableMetrics = true,
                WorkerId = "worker-integration",
                WorkerIncarnation = 1,
                Role = "worker",
                PoolName = "integration",
            };

            options.HttpTransport = new HttpTransportOptions
            {
                SsrfPolicy = SsrfPolicy.ForLocalTestServer(server.Port),
            };

            options.RequestExecutor = new FixedRequestExecutorOptions
            {
                SourceBaseUris = new Dictionary<string, Uri>(StringComparer.Ordinal)
                {
                    [AcceptanceVerticalSliceSpider.SourceId] = server.BaseAddress,
                },
            };

            options.InitialResourcePolicies = initialPolicies;
            options.AdditionalLogSink = new SlowCapturingSink(capturedLogs, delayMs: 0);
            options.ConfigureSpiders = registry => GeneratedSpiderRegistry.Instance.Register(registry);
        });

        return services;
    }

    private sealed record D11CohortResult(
        int TotalExecutions,
        int SucceededCount,
        int FailedCount,
        int CancelledCount,
        string[] SortedResults,
        long TotalConcurrencyGranted,
        long TotalRateConsumed,
        long ActivePermitsAfter,
        long ObserverExceptionCount,
        long PeakBufferedLogBytes,
        ExecutionStartSnapshot[] CapturedStarts,
        ExecutionCompleteSnapshot[] CapturedCompletes,
        LogEvent[] CapturedLogEvents);

    private sealed class RecordingResultSink : IResultSink
    {
        private readonly ConcurrentQueue<ResultEmission> _results = new();

        public string SinkId => "integration-recording-sink";

        public IReadOnlyCollection<ResultEmission> Results => _results;

        public ValueTask WriteBatchAsync(RunId runId, IReadOnlyList<ResultEmission> results, CancellationToken ct = default)
        {
            for (var i = 0; i < results.Count; i++)
            {
                _results.Enqueue(results[i]);
            }

            return ValueTask.CompletedTask;
        }

        public T DeserializeSingle<T>(string resultKey)
        {
            var match = _results.Single(r => string.Equals(r.ResultKey, resultKey, StringComparison.Ordinal));
            return SpiderJsonSerializer.Deserialize<T>(match.PayloadUtf8);
        }

        public List<T> DeserializeAll<T>()
        {
            var targetName = typeof(T).FullName ?? typeof(T).Name;
            var shortName = typeof(T).Name;
            var list = new List<T>();
            foreach (var r in _results)
            {
                if (string.Equals(r.SchemaName, targetName, StringComparison.Ordinal) ||
                    r.SchemaName.EndsWith(shortName, StringComparison.Ordinal))
                {
                    list.Add(SpiderJsonSerializer.Deserialize<T>(r.PayloadUtf8));
                }
            }

            return list;
        }
    }

    private sealed class ConcurrentThrowingObserver(
        ConcurrentQueue<ExecutionStartSnapshot> starts,
        ConcurrentQueue<ExecutionCompleteSnapshot> completes) : IExecutionObserver
    {
        public void OnStarted(in ExecutionStartSnapshot snapshot)
        {
            starts.Enqueue(snapshot);
            throw new InvalidOperationException("Injected OnStarted observer fault");
        }

        public void OnCompleted(in ExecutionCompleteSnapshot snapshot)
        {
            completes.Enqueue(snapshot);
            throw new InvalidOperationException("Injected OnCompleted observer fault");
        }
    }

    private sealed class SlowCapturingSink(ConcurrentQueue<LogEvent> captured, int delayMs) : ILogEventSink
    {
        public void Emit(LogEvent logEvent)
        {
            if (delayMs > 0)
            {
                Thread.Sleep(delayMs);
            }

            captured.Enqueue(logEvent);
        }
    }
}
