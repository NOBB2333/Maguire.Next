using System.Diagnostics.Metrics;
using System.Globalization;
using System.Text;
using System.Text.Json;
using Crawler.Abstractions.ControlPlane;
using Crawler.Abstractions.Execution;
using Crawler.Abstractions.Identifiers;
using Crawler.Abstractions.Ports;
using Crawler.Abstractions.StateMachines;
using Crawler.Hosting.Api;
using Crawler.Hosting.ControlPlane;
using Crawler.Hosting.Grpc.V1;
using Crawler.Hosting.Plugins.Development;
using Crawler.Hosting.Plugins.Loading;
using Crawler.Hosting.Plugins.Packaging;
using Crawler.Runtime.Execution;
using Crawler.Runtime.Observability;
using Crawler.Scheduling.Resources;
using Crawler.Scheduling.Triggers;
using Crawler.Sdk.Client;
using Crawler.Sdk.Registration;
using Google.Protobuf;
using Microsoft.AspNetCore.Http;
using Xunit;

namespace Crawler.Tests.Unit;

public sealed class ControlPlaneAndApiTests
{
    [Fact]
    public async Task Idempotency_SameBodyReplays_DifferentBodyReturns409Conflict_AndTenantsAreIsolated()
    {
        var store = new InMemoryControlPlaneStore();
        var bodyA = """{"input":{"sku":"A-100"},"waitTimeoutMs":1000}""";
        var bodyB = """{"input":{"sku":"B-200"},"waitTimeoutMs":1000}""";
        var hashA = ComputeSha256Hex(bodyA);
        var hashB = ComputeSha256Hex(bodyB);

        // 1. First claim succeeds.
        var claim1 = await store.TryClaimIdempotencyAsync("tenant-a", "POST:/v1/invoke", "idem-1", hashA);
        Assert.Equal(IdempotencyClaimOutcome.Claimed, claim1.Outcome);

        // Concurrent in-progress claim with identical body returns InProgress; different body returns Conflict!
        var concurrentSame = await store.TryClaimIdempotencyAsync("tenant-a", "POST:/v1/invoke", "idem-1", hashA);
        Assert.Equal(IdempotencyClaimOutcome.InProgress, concurrentSame.Outcome);

        var concurrentDiff = await store.TryClaimIdempotencyAsync("tenant-a", "POST:/v1/invoke", "idem-1", hashB);
        Assert.Equal(IdempotencyClaimOutcome.Conflict, concurrentDiff.Outcome);

        // 2. Complete the claim.
        await store.CompleteIdempotencyAsync("tenant-a", "POST:/v1/invoke", "idem-1", 200, """{"invocationId":"inv-01"}""");

        // 3. Replay with identical body returns stored response.
        var replay = await store.TryClaimIdempotencyAsync("tenant-a", "POST:/v1/invoke", "idem-1", hashA);
        Assert.Equal(IdempotencyClaimOutcome.Replay, replay.Outcome);
        Assert.NotNull(replay.ExistingEntry);
        Assert.Equal(200, replay.ExistingEntry!.StatusCode);
        Assert.Equal("""{"invocationId":"inv-01"}""", replay.ExistingEntry.ResponseJson);

        // 4. Same key with DIFFERENT body SHA-256 MUST return Conflict (HTTP 409).
        var conflict = await store.TryClaimIdempotencyAsync("tenant-a", "POST:/v1/invoke", "idem-1", hashB);
        Assert.Equal(IdempotencyClaimOutcome.Conflict, conflict.Outcome);

        // 5. Different tenant using the same Idempotency-Key MUST NOT collide or read tenant-a's response.
        var tenantBClaim = await store.TryClaimIdempotencyAsync("tenant-b", "POST:/v1/invoke", "idem-1", hashB);
        Assert.Equal(IdempotencyClaimOutcome.Claimed, tenantBClaim.Outcome);

        // 6. Failed claim release allows retry.
        await store.ReleaseFailedIdempotencyAsync("tenant-b", "POST:/v1/invoke", "idem-1");
        var retryClaim = await store.TryClaimIdempotencyAsync("tenant-b", "POST:/v1/invoke", "idem-1", hashB);
        Assert.Equal(IdempotencyClaimOutcome.Claimed, retryClaim.Outcome);
    }

    [Fact]
    public async Task Coordinator_ExecuteIdempotentAsync_ReplaysWithoutReexecuting_AndThrows409OnMismatch()
    {
        var frontier = new StubNoOpFrontierStore();
        var controlStore = new InMemoryControlPlaneStore(frontier);
        using var coordinator = CreateCoordinator(frontier, controlStore);
        var principal = new TenantPrincipal("tenant-a", "user-a", new HashSet<string> { "*" }, false);

        var executionCount = 0;
        var body1 = Encoding.UTF8.GetBytes("""{"x":1}""");
        var body2 = Encoding.UTF8.GetBytes("""{"x":2}""");

        var first = await coordinator.ExecuteIdempotentAsync(
            principal,
            "POST:/v1/runs",
            "key-abc",
            body1,
            _ =>
            {
                Interlocked.Increment(ref executionCount);
                return ValueTask.FromResult((201, (object)new { runId = "r-100", count = executionCount }));
            });

        Assert.False(first.WasReplay);
        Assert.Equal(201, first.StatusCode);
        Assert.Equal(1, executionCount);

        var second = await coordinator.ExecuteIdempotentAsync(
            principal,
            "POST:/v1/runs",
            "key-abc",
            body1,
            _ =>
            {
                Interlocked.Increment(ref executionCount);
                return ValueTask.FromResult((201, (object)new { runId = "r-999" }));
            });

        Assert.True(second.WasReplay);
        Assert.Equal(201, second.StatusCode);
        Assert.Equal(first.ResponseJson, second.ResponseJson);
        Assert.Equal(1, executionCount);

        var ex = await Assert.ThrowsAsync<ControlPlaneConflictException>(() =>
            coordinator.ExecuteIdempotentAsync(
                principal,
                "POST:/v1/runs",
                "key-abc",
                body2,
                _ => ValueTask.FromResult((201, (object)new { runId = "r-conflict" }))).AsTask());

        Assert.Equal(409, ex.StatusCode);
        Assert.Equal("idempotency_conflict", ex.ErrorCode);
    }

    [Fact]
    public async Task Coordinator_InvalidCursor_RejectedWith400BadRequest()
    {
        var frontier = new StubNoOpFrontierStore();
        var controlStore = new InMemoryControlPlaneStore(frontier);
        using var coordinator = CreateCoordinator(frontier, controlStore);

        var now = DateTimeOffset.UtcNow;
        var runId = new RunId("run-cursor-1");
        controlStore.SeedRun(new RunView(
            runId,
            new TenantId("tenant-a"),
            new SolutionId("sol-1"),
            new SpiderId("spider-1"),
            "pkg-1",
            "1.0.0",
            "hash-1",
            "schema-1",
            RunState.Running,
            null,
            new PolicyRevision(1),
            false,
            now,
            now,
            null,
            now));

        var principal = new TenantPrincipal("tenant-a", "user-a", new HashSet<string> { "*" }, false);

        // Non-integer result cursor must be rejected with HTTP 400.
        var badResultEx = await Assert.ThrowsAsync<ControlPlaneValidationException>(() =>
            coordinator.QueryRunResultsAsync(
                principal,
                runId.Value,
                taskIdRaw: null,
                businessKey: null,
                sourceId: null,
                operationName: null,
                cursorRaw: "not-a-valid-long-cursor",
                limit: 10).AsTask());
        Assert.Equal(400, badResultEx.StatusCode);

        // Non-numeric task cursor and invalid task state must be rejected with HTTP 400.
        var badTaskCursorEx = await Assert.ThrowsAsync<ControlPlaneValidationException>(() =>
            coordinator.QueryRunTasksAsync(
                principal,
                runId.Value,
                businessKey: null,
                sourceId: null,
                operationName: null,
                stateRaw: null,
                cursorRaw: "bad-task-id",
                limit: 10).AsTask());
        Assert.Equal(400, badTaskCursorEx.StatusCode);

        var badStateEx = await Assert.ThrowsAsync<ControlPlaneValidationException>(() =>
            coordinator.QueryRunTasksAsync(
                principal,
                runId.Value,
                businessKey: null,
                sourceId: null,
                operationName: null,
                stateRaw: "NonExistentTaskState",
                cursorRaw: null,
                limit: 10).AsTask());
        Assert.Equal(400, badStateEx.StatusCode);
    }

    [Fact]
    public async Task TenantAuthMiddleware_ProblemDetails_RedactsSecretsAndOmitsStackTraces()
    {
        var options = new ControlPlaneOptions
        {
            EnableAuthentication = true,
            AuthTokens =
            [
                new ConfiguredTenantToken(
                    Token: "tok-valid-secret-999",
                    TenantId: "tenant-a",
                    Subject: "svc-a",
                    IsOperator: false),
            ],
        };
        var auth = new ApiKeyTenantAuthenticator(options);
        using var metrics = new ControlPlaneMetrics();

        // 1. Unauthenticated request returns 401 RFC 9457 ProblemDetails.
        var unauthCtx = CreateHttpContext("GET", "/v1/runs/r-1");
        var mwOk = new TenantAuthMiddleware(_ => Task.CompletedTask);
        await mwOk.InvokeAsync(unauthCtx, auth, options, metrics);
        Assert.Equal(401, unauthCtx.Response.StatusCode);
        Assert.StartsWith("application/problem+json", unauthCtx.Response.ContentType, StringComparison.OrdinalIgnoreCase);

        // 2. Non-operator calling operator-only /metrics returns 403 Forbidden.
        var forbiddenCtx = CreateHttpContext("GET", "/metrics", "Bearer tok-valid-secret-999");
        await mwOk.InvokeAsync(forbiddenCtx, auth, options, metrics);
        Assert.Equal(403, forbiddenCtx.Response.StatusCode);

        // 3. Unexpected exception containing credentials & stack trace MUST be sanitized in ProblemDetails!
        var boomCtx = CreateHttpContext("GET", "/v1/runs/r-1", "Bearer tok-valid-secret-999");
        var mwBoom = new TenantAuthMiddleware(_ => throw new InvalidOperationException(
            "Upstream failure calling https://admin:UltraSecretPwd42@api.internal/v1?access_token=tok_live_secret777 Authorization: Bearer eyJhbGciOiJIUzI1NiJ9.payload.sig"));
        await mwBoom.InvokeAsync(boomCtx, auth, options, metrics);

        Assert.Equal(500, boomCtx.Response.StatusCode);
        Assert.StartsWith("application/problem+json", boomCtx.Response.ContentType, StringComparison.OrdinalIgnoreCase);
        var problemBody = ReadResponseBody(boomCtx);
        Assert.DoesNotContain("UltraSecretPwd42", problemBody, StringComparison.Ordinal);
        Assert.DoesNotContain("tok_live_secret777", problemBody, StringComparison.Ordinal);
        Assert.DoesNotContain("eyJhbGciOiJIUzI1NiJ9", problemBody, StringComparison.Ordinal);
        Assert.DoesNotContain("at Crawler.", problemBody, StringComparison.Ordinal);
        Assert.DoesNotContain("StackTrace", problemBody, StringComparison.OrdinalIgnoreCase);

        using var doc = JsonDocument.Parse(problemBody);
        Assert.Equal(500, doc.RootElement.GetProperty("status").GetInt32());
        Assert.Equal("internal_error", doc.RootElement.GetProperty("code").GetString());
    }

    [Fact]
    public void NativePrometheusMetricsExporter_EnforcesStrictLowCardinalityTagWhitelist()
    {
        var isolatedMeterName = $"Crawler.Test.Prometheus.{Guid.NewGuid():N}";
        using var meter = new Meter(isolatedMeterName, "1.0.0");
        using var exporter = new NativePrometheusMetricsExporter(isolatedMeterName);

        var counter = meter.CreateCounter<long>("crawler.test.requests", unit: "{request}", description: "Test request counter");
        var histogram = meter.CreateHistogram<double>("crawler.test.latency", unit: "ms", description: "Test request latency");

        // Emit measurements containing BOTH whitelisted low-cardinality tags AND forbidden high-cardinality tags!
        counter.Add(
            3,
            new KeyValuePair<string, object?>("pool", "http-default"),
            new KeyValuePair<string, object?>("source_class", "catalog"),
            new KeyValuePair<string, object?>("state", "succeeded"),
            new KeyValuePair<string, object?>("status_class", "2xx"),
            new KeyValuePair<string, object?>("error_category", "none"),
            new KeyValuePair<string, object?>("boundary", "request"),
            new KeyValuePair<string, object?>("kind", "rest"),
            new KeyValuePair<string, object?>("result", "ok"),
            new KeyValuePair<string, object?>("task_id", "task-secret-high-card-001"),
            new KeyValuePair<string, object?>("run_id", "run-secret-high-card-002"),
            new KeyValuePair<string, object?>("url", "https://example.com/item/99999"),
            new KeyValuePair<string, object?>("tenant_id", "tenant-high-card-003"),
            new KeyValuePair<string, object?>("business_key", "order-987654321"));

        histogram.Record(
            42.5,
            new KeyValuePair<string, object?>("kind", "grpc"),
            new KeyValuePair<string, object?>("status_class", "2xx"),
            new KeyValuePair<string, object?>("task_id", "task-hist-999"),
            new KeyValuePair<string, object?>("url", "https://secret.example/x"));

        var text = exporter.RenderPrometheusText();

        // Verify valid Prometheus exposition structure & whitelisted labels.
        Assert.Contains("# TYPE crawler_test_requests counter", text, StringComparison.Ordinal);
        Assert.Contains("# TYPE crawler_test_latency histogram", text, StringComparison.Ordinal);
        Assert.Contains("crawler_test_latency_bucket{", text, StringComparison.Ordinal);
        Assert.Contains("crawler_test_latency_sum{", text, StringComparison.Ordinal);
        Assert.Contains("crawler_test_latency_count{", text, StringComparison.Ordinal);
        Assert.Contains("pool=\"http-default\"", text, StringComparison.Ordinal);
        Assert.Contains("source_class=\"catalog\"", text, StringComparison.Ordinal);
        Assert.Contains("status_class=\"2xx\"", text, StringComparison.Ordinal);
        Assert.Contains("kind=\"grpc\"", text, StringComparison.Ordinal);

        // Verify ZERO high-cardinality tag names OR values leaked!
        Assert.DoesNotContain("task_id", text, StringComparison.OrdinalIgnoreCase);
        Assert.DoesNotContain("run_id", text, StringComparison.OrdinalIgnoreCase);
        Assert.DoesNotContain("url=", text, StringComparison.OrdinalIgnoreCase);
        Assert.DoesNotContain("tenant_id", text, StringComparison.OrdinalIgnoreCase);
        Assert.DoesNotContain("business_key", text, StringComparison.OrdinalIgnoreCase);
        Assert.DoesNotContain("task-secret-high-card-001", text, StringComparison.Ordinal);
        Assert.DoesNotContain("run-secret-high-card-002", text, StringComparison.Ordinal);
        Assert.DoesNotContain("order-987654321", text, StringComparison.Ordinal);
        Assert.DoesNotContain("example.com", text, StringComparison.Ordinal);
    }

    [Fact]
    public async Task RunEvents_RetentionHorizonPrune_SignalsResyncRequiredForStaleCursors()
    {
        var store = new InMemoryControlPlaneStore();
        var runId = new RunId("run-sse-horizon");
        var tenantId = new TenantId("tenant-a");

        var seqs = new List<long>();
        for (var i = 1; i <= 5; i++)
        {
            var ev = await store.AppendRunEventAsync(runId, tenantId, "task.succeeded", $$"""{"i":{{i}}}""");
            seqs.Add(ev.EventSeq);
        }

        Assert.Equal([1L, 2L, 3L, 4L, 5L], seqs);

        // Query within horizon -> no resync needed.
        var page1 = await store.QueryRunEventsAsync(runId, afterEventSeq: 2);
        Assert.False(page1.ResyncRequired);
        Assert.Equal([3L, 4L, 5L], page1.Events.Select(static e => e.EventSeq).ToArray());

        // Prune events strictly older than seq 4 -> retention horizon moves to 4.
        var pruned = await store.PruneRunEventsBeforeAsync(runId, keepFromEventSeq: 4);
        Assert.Equal(3, pruned);

        // Stale cursor (seq=1) MUST receive ResyncRequired = true!
        var stalePage = await store.QueryRunEventsAsync(runId, afterEventSeq: 1);
        Assert.True(stalePage.ResyncRequired);
        Assert.Equal(4L, stalePage.EarliestAvailableSeq);
        Assert.Equal(5L, stalePage.LatestSeq);

        // Cursor at boundary (seq=3 -> next expected is 4 which IS retained!) -> NO resync required!
        var exactBoundary = await store.QueryRunEventsAsync(runId, afterEventSeq: 3);
        Assert.False(exactBoundary.ResyncRequired);
        Assert.Equal([4L, 5L], exactBoundary.Events.Select(static e => e.EventSeq).ToArray());

        // Cursor after retained seq 4 -> returns [5] cleanly.
        var livePage = await store.QueryRunEventsAsync(runId, afterEventSeq: 4);
        Assert.False(livePage.ResyncRequired);
        Assert.Equal([5L], livePage.Events.Select(static e => e.EventSeq).ToArray());
    }

    [Fact]
    public async Task ApiKeyTenantAuthenticator_ValidatesStaticKeys_AndSignedHmacTokens_RejectsTamperedOrExpired()
    {
        var now = new DateTimeOffset(2026, 6, 1, 12, 0, 0, TimeSpan.Zero);
        var fakeTime = new FixedTimeProvider(now);
        const string hmacKey = "unit-test-hmac-signing-key-32bytes!";

        var options = new ControlPlaneOptions
        {
            EnableAuthentication = true,
            BearerHmacSigningKey = hmacKey,
            AuthTokens =
            [
                new ConfiguredTenantToken(
                    Token: "alpha-static-key-001",
                    TenantId: "tenant-alpha",
                    Subject: "alpha-svc",
                    Scopes: ["runs:read", "runs:write"],
                    IsOperator: false),
                new ConfiguredTenantToken(
                    Token: "ops-master-key-002",
                    TenantId: "ops",
                    Subject: "ops-admin",
                    IsOperator: true),
            ],
        };

        var auth = new ApiKeyTenantAuthenticator(options, fakeTime);

        // 1. Static Bearer & X-Api-Key auth.
        var p1 = await auth.AuthenticateAsync("Bearer alpha-static-key-001", null);
        Assert.NotNull(p1);
        Assert.Equal("tenant-alpha", p1!.TenantId);
        Assert.False(p1.IsOperator);
        Assert.True(p1.HasScope("runs:read"));
        Assert.False(p1.HasScope("workers:drain"));

        var pOps = await auth.AuthenticateAsync(null, "ops-master-key-002");
        Assert.NotNull(pOps);
        Assert.True(pOps!.IsOperator);

        // 2. Invalid token rejected.
        Assert.Null(await auth.AuthenticateAsync("Bearer wrong-token", null));
        Assert.Null(await auth.AuthenticateAsync(null, null));

        // 3. Valid signed HMAC-SHA256 bearer token.
        var signed = ApiKeyTenantAuthenticator.IssueSignedBearerToken(
            hmacKey,
            "tenant-beta",
            "beta-worker",
            ["invoke"],
            isOperator: false,
            expiresAtUtc: now.AddMinutes(10));
        var pSigned = await auth.AuthenticateAsync($"Bearer {signed}", null);
        Assert.NotNull(pSigned);
        Assert.Equal("tenant-beta", pSigned!.TenantId);
        Assert.Equal("beta-worker", pSigned.Subject);
        Assert.True(pSigned.HasScope("invoke"));
        Assert.False(pSigned.IsOperator);

        // 4. Tampered signature rejected.
        var tampered = signed[..^2] + (signed.EndsWith('A') ? "BB" : "AA");
        Assert.Null(await auth.AuthenticateAsync($"Bearer {tampered}", null));

        // 5. Expired token rejected.
        var expired = ApiKeyTenantAuthenticator.IssueSignedBearerToken(
            hmacKey,
            "tenant-beta",
            "beta-worker",
            ["invoke"],
            isOperator: false,
            expiresAtUtc: now.AddSeconds(-1));
        Assert.Null(await auth.AuthenticateAsync($"Bearer {expired}", null));
    }

    [Fact]
    public void CrawlerGrpcWireCodec_ByteForByteRoundTrip_MatchesProtocGeneratedMessages()
    {
        // 1. InvokeOperationGrpcRequest (SDK -> Hosting protoc parser).
        var invokeReq = new RemoteInvokeRequest(
            Input: new { sku = "SKU-42", qty = 3 },
            BusinessKey: "bk-42",
            SourceId: "src-catalog",
            WaitTimeoutMs: 4500,
            MaxAttempts: 4,
            Version: "1.2.3",
            IdempotencyKey: "idem-grpc-42");
        var encodedInvoke = CrawlerGrpcWireCodec.EncodeInvokeRequest("spider.catalog", "catalog.query", invokeReq);
        var parsedInvoke = InvokeOperationGrpcRequest.Parser.ParseFrom(encodedInvoke);
        Assert.Equal("spider.catalog", parsedInvoke.SpiderId);
        Assert.Equal("catalog.query", parsedInvoke.OperationName);
        Assert.Contains("SKU-42", parsedInvoke.InputJson, StringComparison.Ordinal);
        Assert.Equal("bk-42", parsedInvoke.BusinessKey);
        Assert.Equal("src-catalog", parsedInvoke.SourceId);
        Assert.Equal(4500, parsedInvoke.WaitTimeoutMs);
        Assert.Equal(4, parsedInvoke.MaxAttempts);
        Assert.Equal("1.2.3", parsedInvoke.Version);
        Assert.Equal("idem-grpc-42", parsedInvoke.IdempotencyKey);

        // 2. InvokeOperationGrpcResponse (Hosting protoc serializer -> SDK decoder).
        var created = new DateTimeOffset(2026, 6, 1, 10, 0, 0, TimeSpan.Zero);
        var completed = created.AddMilliseconds(250);
        var protoInvokeResp = new InvokeOperationGrpcResponse
        {
            InvocationId = "inv-1",
            RunId = "run-1",
            TaskId = "task-1",
            TenantId = "tenant-a",
            SpiderId = "spider.catalog",
            SpiderVersion = "1.2.3",
            OperationName = "catalog.query",
            BusinessKey = "bk-42",
            RunState = "Completed",
            TaskState = "Succeeded",
            Completed = true,
            HttpStatusCode = 200,
            ResultJson = """{"title":"Widget","price":19.99}""",
            ResultRefUrl = "/v1/results/77",
            InlineTruncated = true,
            ErrorCategory = "None",
            ErrorSummary = "",
            AttemptCount = 1,
            CreatedAtUtc = created.ToString("O", CultureInfo.InvariantCulture),
            CompletedAtUtc = completed.ToString("O", CultureInfo.InvariantCulture),
        };
        var decodedInvoke = CrawlerGrpcWireCodec.DecodeInvokeResponse(protoInvokeResp.ToByteArray());
        Assert.Equal("inv-1", decodedInvoke.InvocationId);
        Assert.Equal("run-1", decodedInvoke.RunId);
        Assert.Equal("task-1", decodedInvoke.TaskId);
        Assert.Equal("tenant-a", decodedInvoke.TenantId);
        Assert.Equal("1.2.3", decodedInvoke.SpiderVersion);
        Assert.True(decodedInvoke.Completed);
        Assert.Equal(200, decodedInvoke.StatusCode);
        Assert.True(decodedInvoke.InlineTruncated);
        Assert.Equal("/v1/results/77", decodedInvoke.ResultRef?.Url);
        Assert.Equal("Widget", decodedInvoke.Result!.Value.GetProperty("title").GetString());
        Assert.Equal(created, decodedInvoke.CreatedAtUtc);
        Assert.Equal(completed, decodedInvoke.CompletedAtUtc);

        // 3. GetCapabilitiesResponse (Hosting -> SDK).
        var protoCap = new GetCapabilitiesResponse
        {
            ApiVersion = "v1",
            Role = "all",
            WorkerId = "w-01",
            StorageProvider = "postgres",
            SdkVersion = "7.0.0",
            MaxSyncWaitTimeoutMs = 30000,
            InlineResultMaxBytes = 262144,
        };
        protoCap.Features.AddRange(["unified-runtime", "grpc-control-v1"]);
        var decodedCap = CrawlerGrpcWireCodec.DecodeCapabilities(protoCap.ToByteArray());
        Assert.Equal("v1", decodedCap.ApiVersion);
        Assert.Equal("postgres", decodedCap.StorageProvider);
        Assert.Equal(30000, decodedCap.MaxSyncWaitTimeoutMs);
        Assert.Equal(["unified-runtime", "grpc-control-v1"], decodedCap.Features);

        // 4. CreateRunGrpcRequest + RunViewGrpc (bidirectional).
        var createReq = new RemoteCreateRunRequest(
            SpiderId: "spider.batch",
            Version: "2.0.0",
            SolutionId: "sol-9",
            IsContinuous: false,
            Seal: true,
            InitialTasks:
            [
                new RemoteTaskInput(
                    TaskKind: "Operation",
                    OperationName: "item.fetch",
                    Input: new { id = 7 },
                    BusinessKey: "item-7",
                    SourceId: "src-1",
                    Priority: "High",
                    MaxAttempts: 5),
            ],
            IdempotencyKey: "run-idem-1");
        var parsedCreate = CreateRunGrpcRequest.Parser.ParseFrom(CrawlerGrpcWireCodec.EncodeCreateRunRequest(createReq));
        Assert.Equal("spider.batch", parsedCreate.SpiderId);
        Assert.True(parsedCreate.Seal);
        Assert.Single(parsedCreate.InitialTasks);
        Assert.Equal("item-7", parsedCreate.InitialTasks[0].BusinessKey);
        Assert.Equal(5, parsedCreate.InitialTasks[0].MaxAttempts);

        // 5. PauseRunGrpcRequest + ControlOperationGrpcResponse + ReplayTask + RunEventGrpc.
        var parsedPause = PauseRunGrpcRequest.Parser.ParseFrom(
            CrawlerGrpcWireCodec.EncodePauseRunRequest("run-1", "GracefulDrain", expectedRevision: 4));
        Assert.Equal("run-1", parsedPause.RunId);
        Assert.Equal("GracefulDrain", parsedPause.Mode);
        Assert.Equal(4L, parsedPause.ExpectedRevision);

        var protoEvent = new RunEventGrpcMessage
        {
            EventSeq = 19,
            RunId = "run-1",
            EventType = "task.succeeded",
            PayloadJson = """{"taskId":"t-1"}""",
            OccurredAtUtc = completed.ToString("O", CultureInfo.InvariantCulture),
            IsSnapshot = false,
            ResyncRequired = true,
        };
        var decodedEvent = CrawlerGrpcWireCodec.DecodeRunEvent(protoEvent.ToByteArray());
        Assert.Equal(19L, decodedEvent.EventSeq);
        Assert.Equal("task.succeeded", decodedEvent.EventType);
        Assert.True(decodedEvent.ResyncRequired);
        Assert.False(decodedEvent.IsSnapshot);

        var parsedWatch = WatchRunEventsGrpcRequest.Parser.ParseFrom(
            CrawlerGrpcWireCodec.EncodeWatchRunEventsRequest("run-1", afterEventSeq: 10, stopWhenTerminal: true));
        Assert.Equal("run-1", parsedWatch.RunId);
        Assert.Equal(10L, parsedWatch.AfterEventSeq);
        Assert.True(parsedWatch.StopWhenTerminal);
    }

    [Fact]
    public async Task TenantAuthMiddleware_GrpcContentTypeSpoof_AndTrailingSlash_CannotBypassAuthOrOperatorGuard()
    {
        // Regression test for WP09-01 & WP09-04.
        var options = new ControlPlaneOptions
        {
            EnableAuthentication = true,
            AuthTokens =
            [
                new ConfiguredTenantToken("tok-tenant-a", "tenant-a", "svc-a", IsOperator: false),
                new ConfiguredTenantToken("tok-ops", "ops", "admin", IsOperator: true),
            ],
        };
        var auth = new ApiKeyTenantAuthenticator(options);
        using var metrics = new ControlPlaneMetrics();
        var mw = new TenantAuthMiddleware(_ => Task.CompletedTask);

        // 1. Spoofing Content-Type: application/grpc on /metrics or /v1/spiders MUST NOT bypass auth!
        var spoofMetrics = CreateHttpContext("GET", "/metrics");
        spoofMetrics.Request.ContentType = "application/grpc";
        await mw.InvokeAsync(spoofMetrics, auth, options, metrics);
        Assert.Equal(401, spoofMetrics.Response.StatusCode);

        var spoofSpiders = CreateHttpContext("GET", "/v1/spiders");
        spoofSpiders.Request.ContentType = "application/grpc+proto";
        await mw.InvokeAsync(spoofSpiders, auth, options, metrics);
        Assert.Equal(401, spoofSpiders.Response.StatusCode);

        // 2. Trailing slashes on /metrics/ and /v1/workers/ MUST NOT bypass auth or operator guards!
        var slashMetricsAnon = CreateHttpContext("GET", "/metrics/");
        await mw.InvokeAsync(slashMetricsAnon, auth, options, metrics);
        Assert.Equal(401, slashMetricsAnon.Response.StatusCode);

        var slashMetricsTenant = CreateHttpContext("GET", "/metrics///", "Bearer tok-tenant-a");
        await mw.InvokeAsync(slashMetricsTenant, auth, options, metrics);
        Assert.Equal(403, slashMetricsTenant.Response.StatusCode);

        var slashWorkersTenant = CreateHttpContext("GET", "/v1/workers/", "Bearer tok-tenant-a");
        await mw.InvokeAsync(slashWorkersTenant, auth, options, metrics);
        Assert.Equal(403, slashWorkersTenant.Response.StatusCode);

        // 3. Non-operator PATCH /v1/resource-policies/* MUST return 403 Forbidden (WP09-04)!
        var patchPolicyTenant = CreateHttpContext("PATCH", "/v1/resource-policies/tenant/tenant-a", "Bearer tok-tenant-a");
        await mw.InvokeAsync(patchPolicyTenant, auth, options, metrics);
        Assert.Equal(403, patchPolicyTenant.Response.StatusCode);

        // 4. Operator with /metrics/ succeeds.
        var slashMetricsOps = CreateHttpContext("GET", "/metrics/", "Bearer tok-ops");
        await mw.InvokeAsync(slashMetricsOps, auth, options, metrics);
        Assert.Equal(200, slashMetricsOps.Response.StatusCode);
    }

    [Fact]
    public async Task Coordinator_DevSessionAccess_FailsClosedOnImmutableSessionTenantId()
    {
        // Regression test for WP09-05: session created directly in DevelopmentSessionManager (outside Coordinator)
        // still carries immutable TenantId and fails CLOSED for other tenants!
        var tempRoot = Path.Combine(Path.GetTempPath(), $"crawler-dev-wp0905-{Guid.NewGuid():N}");
        Directory.CreateDirectory(tempRoot);
        try
        {
            var pkgOpts = new PluginPackagingOptions { StoreRootPath = tempRoot };
            using var installer = new SpiderPackageStagingInstaller(pkgOpts);
            using var devMgr = new DevelopmentSessionManager(installer);

            var session = await devMgr.CreateSessionAsync("alice", tenantId: "tenant-a");
            Assert.Equal("tenant-a", session.TenantId);

            var frontier = new StubNoOpFrontierStore();
            var controlStore = new InMemoryControlPlaneStore(frontier);
            using var coordinator = new ControlPlaneCoordinator(
                frontier,
                controlStore,
                new InMemoryQuotaGrantAuthority(),
                new InMemorySchedulePlanStore(),
                new CronosTriggerEngine(new InMemorySchedulePlanStore(), new CronosTriggerEngineOptions()),
                new SpiderRegistrationRegistry(),
                new StubNoOpRequestExecutor(),
                new InMemorySessionStore(),
                new ExecutionObserverDispatcher(new RuntimeObservabilityOptions()),
                new PipelineProcessor(new PipelineOptions()),
                new ControlPlaneEventHub(),
                new ControlPlaneOptions(),
                pluginLifecycle: null,
                devSessions: devMgr);

            var tenantA = new TenantPrincipal("tenant-a", "alice", new HashSet<string> { "dev:write" }, false);
            var tenantB = new TenantPrincipal("tenant-b", "bob", new HashSet<string> { "dev:write" }, false);

            var fetched = await coordinator.GetDevSessionAsync(tenantA, session.SessionId);
            Assert.Equal("tenant-a", fetched.TenantId);

            await Assert.ThrowsAsync<ControlPlaneForbiddenException>(() =>
                coordinator.GetDevSessionAsync(tenantB, session.SessionId).AsTask());
            await Assert.ThrowsAsync<ControlPlaneForbiddenException>(() =>
                coordinator.CloseDevSessionAsync(tenantB, session.SessionId).AsTask());
        }
        finally
        {
            if (Directory.Exists(tempRoot))
            {
                Directory.Delete(tempRoot, recursive: true);
            }
        }
    }

    [Fact]
    public async Task ControlPlaneEventHub_RefCountedMaps_ReturnToZeroAfterDisposeAndTimeout()
    {
        // Regression test for WP09-08: zero retained entries in _taskWaiters or _runSignals after waiter/SSE exit!
        var hub = new ControlPlaneEventHub();
        var taskId = new GlobalTaskId(991001);
        var runId = new RunId("run-hub-refcount");

        // 1. Disposing a registered task waiter cleans up immediately (zero leak on 202 timeout/disconnect!).
        using (var reg = hub.RegisterTaskTerminalWaiter(taskId))
        {
            Assert.Equal(1, hub.ActiveTaskWaiterCount);
            Assert.False(reg.Task.IsCompleted);
        }

        Assert.Equal(0, hub.ActiveTaskWaiterCount);

        // 2. Concurrent waiters + terminal notification completes all and cleans up immediately.
        using (var reg1 = hub.RegisterTaskTerminalWaiter(taskId))
        using (var reg2 = hub.RegisterTaskTerminalWaiter(taskId))
        {
            Assert.Equal(1, hub.ActiveTaskWaiterCount);
            hub.NotifyTaskTerminal(taskId, TaskState.Succeeded);
            var results = await Task.WhenAll(reg1.Task, reg2.Task);
            Assert.All(results, static r => Assert.Equal(TaskState.Succeeded, r));
            Assert.Equal(0, hub.ActiveTaskWaiterCount);
        }

        Assert.Equal(0, hub.ActiveTaskWaiterCount);

        // 3. Ref-counted SSE/gRPC run event subscriptions clean up to 0 on Dispose.
        using (var s1 = hub.SubscribeRunEvents(runId))
        {
            using (var s2 = hub.SubscribeRunEvents(runId))
            {
                Assert.Equal(1, hub.ActiveRunSignalCount);
                hub.NotifyRunEvent(runId, 42);
                Assert.True(await ControlPlaneEventHub.WaitForRunEventAsync(s1, 41, TimeSpan.FromSeconds(1), CancellationToken.None));
                Assert.True(await ControlPlaneEventHub.WaitForRunEventAsync(s2, 41, TimeSpan.FromSeconds(1), CancellationToken.None));
            }

            Assert.Equal(1, hub.ActiveRunSignalCount);
        }

        Assert.Equal(0, hub.ActiveRunSignalCount);
    }

    [Fact]
    public void NativePrometheusMetricsExporter_ObservableCounterFlat_UpDownAdditive_LabelDedup_HelpEscaping()
    {
        // Regression test for WP09-11.
        var meterName = $"Crawler.Test.WP0911.{Guid.NewGuid():N}";
        using var meter = new Meter(meterName, "1.0.0");
        using var exporter = new NativePrometheusMetricsExporter(meterName);

        var obsCounterVal = 42L;
        _ = meter.CreateObservableCounter<long>(
            "crawler.wp0911.obs_total",
            observeValue: () => new Measurement<long>(obsCounterVal, new KeyValuePair<string, object?>("kind", "rest")),
            description: "Help with \\backslash and\r\nnewline");

        var upDown = meter.CreateUpDownCounter<long>(
            "crawler.wp0911.inflight",
            description: "Active items");
        upDown.Add(5, new KeyValuePair<string, object?>("Pool", "alpha"), new KeyValuePair<string, object?>("pool", "beta"));
        upDown.Add(-2, new KeyValuePair<string, object?>("Pool", "alpha"), new KeyValuePair<string, object?>("pool", "beta"));

        // Scrape 3 times in a row -> ObservableCounter MUST stay 42 (NEVER inflate to 84/126!).
        var scrape1 = exporter.RenderPrometheusText();
        var scrape2 = exporter.RenderPrometheusText();
        var scrape3 = exporter.RenderPrometheusText();

        Assert.Contains("# HELP crawler_wp0911_obs_total Help with \\\\backslash and\\nnewline", scrape1, StringComparison.Ordinal);
        Assert.DoesNotContain("\r", scrape1, StringComparison.Ordinal);
        Assert.Contains("crawler_wp0911_obs_total{kind=\"rest\"} 42", scrape1, StringComparison.Ordinal);
        Assert.Contains("crawler_wp0911_obs_total{kind=\"rest\"} 42", scrape2, StringComparison.Ordinal);
        Assert.Contains("crawler_wp0911_obs_total{kind=\"rest\"} 42", scrape3, StringComparison.Ordinal);

        // UpDownCounter MUST sum deltas (+5 + -2 = 3), and mixed-case duplicate tag ("Pool"+"pool") MUST deduplicate!
        Assert.Contains("# TYPE crawler_wp0911_inflight gauge", scrape3, StringComparison.Ordinal);
        Assert.Contains("crawler_wp0911_inflight{pool=\"beta\"} 3", scrape3, StringComparison.Ordinal);
        Assert.DoesNotContain("pool=\"alpha\",pool=\"beta\"", scrape3, StringComparison.Ordinal);
    }

    [Fact]
    public void CrawlerGrpcWireCodec_Proto3Defaults_OptionalZeroWaitTimeout_AndExtendedFields_RoundTrip()
    {
        // Regression test for WP09-12.
        // 1. WaitTimeoutMs = 0 MUST set HasWaitTimeoutMs = true & WaitTimeoutMs = 0, while null leaves HasWaitTimeoutMs = false!
        var zeroWaitBytes = CrawlerGrpcWireCodec.EncodeInvokeRequest("sp", "op", new RemoteInvokeRequest(WaitTimeoutMs: 0));
        var parsedZero = InvokeOperationGrpcRequest.Parser.ParseFrom(zeroWaitBytes);
        Assert.True(parsedZero.HasWaitTimeoutMs);
        Assert.Equal(0, parsedZero.WaitTimeoutMs);

        var nullWaitBytes = CrawlerGrpcWireCodec.EncodeInvokeRequest("sp", "op", new RemoteInvokeRequest(WaitTimeoutMs: null));
        var parsedNull = InvokeOperationGrpcRequest.Parser.ParseFrom(nullWaitBytes);
        Assert.False(parsedNull.HasWaitTimeoutMs);

        // 2. Proto3 defaults on OperationGrpcInfo (IsPublic = false, SchemaVersion = 0) MUST decode faithfully!
        var listResp = new ListSpidersResponse();
        var sp = new SpiderGrpcSummary { SpiderId = "sp-1", PackageId = "pkg-1", State = "Active" };
        sp.Operations.Add(new OperationGrpcInfo
        {
            OperationId = "internal.op",
            InputType = "string",
            OutputType = "string",
            SchemaVersion = 0,
            IsPublic = false,
            Idempotency = "NonIdempotent",
        });
        listResp.Items.Add(sp);
        var decodedSpiders = CrawlerGrpcWireCodec.DecodeListSpiders(listResp.ToByteArray());
        var decodedOp = Assert.Single(Assert.Single(decodedSpiders).Operations);
        Assert.False(decodedOp.IsPublic);
        Assert.Equal(0, decodedOp.SchemaVersion);

        // 3. Extended fields: Priority, DedupPolicy, ProducerId, and ResultRef metadata round-trip byte-for-byte!
        var createReq = new RemoteCreateRunRequest(
            SpiderId: "sp-1",
            ProducerId: "prod-alpha",
            InitialTasks:
            [
                new RemoteTaskInput(
                    TaskKind: "Operation",
                    OperationName: "op",
                    Priority: "Critical",
                    DedupPolicy: "RunScope",
                    MaxAttempts: 2),
            ]);
        var parsedCreate = CreateRunGrpcRequest.Parser.ParseFrom(CrawlerGrpcWireCodec.EncodeCreateRunRequest(createReq));
        Assert.Equal("prod-alpha", parsedCreate.ProducerId);
        Assert.Equal("Critical", parsedCreate.InitialTasks[0].Priority);
        Assert.Equal("RunScope", parsedCreate.InitialTasks[0].DedupPolicy);

        var protoResp = new InvokeOperationGrpcResponse
        {
            InvocationId = "inv-ref",
            RunId = "run-ref",
            TaskId = "55",
            ResultRefUrl = "/v1/results/55",
            ResultRefId = "55",
            ResultRefSchema = "CatalogItem:v2",
            ResultRefBytes = 65536,
            ResultRefSha256 = "abcdef0123456789",
            InlineTruncated = true,
            HttpStatusCode = 200,
        };
        var decodedResp = CrawlerGrpcWireCodec.DecodeInvokeResponse(protoResp.ToByteArray());
        Assert.NotNull(decodedResp.ResultRef);
        Assert.Equal("55", decodedResp.ResultRef!.ResultId);
        Assert.Equal("/v1/results/55", decodedResp.ResultRef.Url);
        Assert.Equal("CatalogItem:v2", decodedResp.ResultRef.SchemaRef);
        Assert.Equal(65536, decodedResp.ResultRef.PayloadBytes);
        Assert.Equal("abcdef0123456789", decodedResp.ResultRef.ContentSha256);
    }

    [Fact]
    public async Task InMemoryControlPlaneStore_ClaimDueWebhookDeliveries_ZeroBrokerStarvation_AndAtomicLeaseDisjoint()
    {
        // Regression test for WP09-R2-01 & WP09-R2-04.
        var store = new InMemoryControlPlaneStore();
        var tenant = new TenantId("tenant-hook");
        var now = new DateTimeOffset(2026, 6, 1, 12, 0, 0, TimeSpan.Zero);

        await store.CreateSubscriptionAsync(new SubscriptionRecord("sub-kafka", tenant, SubscriptionTargetKind.Kafka, "topic-a", ["*"], null, Enabled: true, now));
        await store.CreateSubscriptionAsync(new SubscriptionRecord("sub-rmq", tenant, SubscriptionTargetKind.RabbitMq, "q-a", ["*"], null, Enabled: true, now));
        await store.CreateSubscriptionAsync(new SubscriptionRecord("sub-hook-off", tenant, SubscriptionTargetKind.Webhook, "https://off.example/h", ["*"], null, Enabled: false, now));
        await store.CreateSubscriptionAsync(new SubscriptionRecord("sub-hook-on", tenant, SubscriptionTargetKind.Webhook, "https://on.example/h", ["*"], null, Enabled: true, now));

        // Seed 45 older non-webhook / disabled-webhook deliveries BEFORE the enabled webhook deliveries!
        for (var i = 0; i < 15; i++)
        {
            await store.RecordDeliveryAsync(new SubscriptionDeliveryRecord($"del-kafka-{i:D3}", "sub-kafka", tenant, i + 1, 0, SubscriptionDeliveryStatus.Pending, null, null, now.AddSeconds(-100 + i), null, "task.succeeded", "{}", now.AddSeconds(-100 + i)));
            await store.RecordDeliveryAsync(new SubscriptionDeliveryRecord($"del-rmq-{i:D3}", "sub-rmq", tenant, i + 1, 0, SubscriptionDeliveryStatus.Pending, null, null, now.AddSeconds(-80 + i), null, "task.succeeded", "{}", now.AddSeconds(-80 + i)));
            await store.RecordDeliveryAsync(new SubscriptionDeliveryRecord($"del-off-{i:D3}", "sub-hook-off", tenant, i + 1, 0, SubscriptionDeliveryStatus.Pending, null, null, now.AddSeconds(-60 + i), null, "task.succeeded", "{}", now.AddSeconds(-60 + i)));
        }

        for (var i = 0; i < 4; i++)
        {
            await store.RecordDeliveryAsync(new SubscriptionDeliveryRecord($"del-web-{i:D3}", "sub-hook-on", tenant, 100 + i, 0, SubscriptionDeliveryStatus.Pending, null, null, now.AddSeconds(-10 + i), null, "task.succeeded", "{}", now.AddSeconds(-10 + i)));
        }

        // Two coordinators claim simultaneously with limit=2 -> strictly disjoint webhook rows, zero Kafka/RMQ/disabled rows!
        var c1 = await store.ClaimDueWebhookDeliveriesAsync(now, TimeSpan.FromSeconds(30), limit: 2);
        var c2 = await store.ClaimDueWebhookDeliveriesAsync(now, TimeSpan.FromSeconds(30), limit: 2);
        var c3 = await store.ClaimDueWebhookDeliveriesAsync(now, TimeSpan.FromSeconds(30), limit: 32);

        Assert.Equal(2, c1.Count);
        Assert.Equal(2, c2.Count);
        Assert.Empty(c3);

        var allClaimed = c1.Concat(c2).Select(static d => d.DeliveryId).ToArray();
        Assert.Equal(4, allClaimed.Distinct(StringComparer.Ordinal).Count());
        Assert.All(c1.Concat(c2), static d => Assert.Equal("sub-hook-on", d.SubscriptionId));

        // After lease expiry (+31s), unclaimed-completion items become claimable again for crash recovery!
        var recovered = await store.ClaimDueWebhookDeliveriesAsync(now.AddSeconds(31), TimeSpan.FromSeconds(30), limit: 32);
        Assert.Equal(4, recovered.Count);
    }

    private static ControlPlaneCoordinator CreateCoordinator(
        IFrontierStore frontier,
        InMemoryControlPlaneStore controlStore)
    {
        var quota = new InMemoryQuotaGrantAuthority();
        var planStore = new InMemorySchedulePlanStore();
        var triggerEngine = new CronosTriggerEngine(planStore, new CronosTriggerEngineOptions());
        var registry = new SpiderRegistrationRegistry();
        var sessionStore = new InMemorySessionStore();
        var observer = new ExecutionObserverDispatcher(new RuntimeObservabilityOptions());
        var pipeline = new PipelineProcessor(new PipelineOptions());
        var hub = new ControlPlaneEventHub();
        var opts = new ControlPlaneOptions();
        return new ControlPlaneCoordinator(
            frontier,
            controlStore,
            quota,
            planStore,
            triggerEngine,
            registry,
            new StubNoOpRequestExecutor(),
            sessionStore,
            observer,
            pipeline,
            hub,
            opts);
    }

    private static DefaultHttpContext CreateHttpContext(string method, string path, string? authorizationHeader = null)
    {
        var ctx = new DefaultHttpContext();
        ctx.Request.Method = method;
        ctx.Request.Path = path;
        if (authorizationHeader is not null)
        {
            ctx.Request.Headers.Authorization = authorizationHeader;
        }

        ctx.Response.Body = new MemoryStream();
        return ctx;
    }

    private static string ReadResponseBody(HttpContext ctx)
    {
        ctx.Response.Body.Position = 0;
        using var reader = new StreamReader(ctx.Response.Body, Encoding.UTF8, leaveOpen: true);
        return reader.ReadToEnd();
    }

    private static string ComputeSha256Hex(string input) =>
        Convert.ToHexStringLower(System.Security.Cryptography.SHA256.HashData(Encoding.UTF8.GetBytes(input)));

    private sealed class FixedTimeProvider(DateTimeOffset utcNow) : TimeProvider
    {
        public override DateTimeOffset GetUtcNow() => utcNow;
    }

    private sealed class StubNoOpRequestExecutor : IRequestExecutor
    {
        public ValueTask<CrawlResponse> ExecuteAsync(
            RequestSpec spec,
            RequestExecutionContext context,
            CancellationToken ct = default) =>
            throw new InvalidOperationException("No HTTP requests expected in this unit test.");

        public ValueTask<CrawlResponse> ExecuteAsync(
            RequestTarget target,
            Func<PreparedRequest> buildPreparedRequest,
            RequestExecutionContext context,
            RetryPolicy? retryPolicy = null,
            IdempotencyClass? idempotencyOverride = null,
            CancellationToken ct = default) =>
            throw new InvalidOperationException("No HTTP requests expected in this unit test.");
    }

    private sealed class StubNoOpFrontierStore : IFrontierStore
    {
        public ValueTask<RunRecord> CreateRunAsync(CreateRunRequest request, RunId? explicitRunId = null, bool startImmediately = true, CancellationToken ct = default) => throw new NotSupportedException();
        public ValueTask<RunRecord?> GetRunAsync(RunId runId, CancellationToken ct = default) => ValueTask.FromResult<RunRecord?>(null);
        public ValueTask<RunRecord> PauseRunAsync(RunId runId, PauseMode mode, PolicyRevision expectedRevision, CancellationToken ct = default) => throw new NotSupportedException();
        public ValueTask<RunRecord> ResumeRunAsync(RunId runId, PolicyRevision expectedRevision, CancellationToken ct = default) => throw new NotSupportedException();
        public ValueTask<RunRecord> CancelRunAsync(RunId runId, PolicyRevision expectedRevision, CancellationToken ct = default) => throw new NotSupportedException();
        public ValueTask<ProducerRecord> RegisterProducerAsync(RunId runId, string producerId, long generation = 1, CancellationToken ct = default) => throw new NotSupportedException();
        public ValueTask<ProducerRecord> SealProducerAsync(RunId runId, string producerId, long generation = 1, CancellationToken ct = default) => throw new NotSupportedException();
        public ValueTask<RunFinalizationResult> TryFinalizeRunAsync(RunId runId, CancellationToken ct = default) => throw new NotSupportedException();
        public ValueTask<IReadOnlyList<TaskSubmissionResult>> SubmitAsync(RunId runId, PartitionId partitionId, IReadOnlyList<TaskSubmissionItem> items, CancellationToken ct = default) => throw new NotSupportedException();
        public ValueTask<IReadOnlyList<ClaimedTask>> ClaimBatchAsync(RunId runId, PartitionId partitionId, WorkerId workerId, int maxCount, TimeSpan leaseDuration, CancellationToken ct = default) => throw new NotSupportedException();
        public ValueTask<IReadOnlyList<LeaseRenewalResult>> RenewLeasesAsync(WorkerId workerId, IReadOnlyList<LeaseRenewalItem> items, TimeSpan leaseExtension, CancellationToken ct = default) => throw new NotSupportedException();
        public ValueTask<IReadOnlyList<CommitItemResult>> CommitBatchAsync(CommitBatchRequest request, CancellationToken ct = default) => throw new NotSupportedException();
        public ValueTask<int> ReleaseAsync(WorkerId workerId, IReadOnlyList<LeaseRenewalItem> items, CancellationToken ct = default) => throw new NotSupportedException();
        public ValueTask<int> RecoverExpiredLeasesAsync(PartitionId partitionId, int maxCount, CancellationToken ct = default) => ValueTask.FromResult(0);
        public ValueTask<int> PromoteDueRetryTasksAsync(PartitionId partitionId, int maxCount, CancellationToken ct = default) => ValueTask.FromResult(0);
        public ValueTask<FrontierProgressSnapshot> GetProgressAsync(RunId runId, CancellationToken ct = default) => throw new NotSupportedException();
        public ValueTask<TaskRecord?> GetTaskAsync(GlobalTaskId taskId, CancellationToken ct = default) => ValueTask.FromResult<TaskRecord?>(null);
        public ValueTask<IReadOnlyList<TaskRecord>> QueryTasksAsync(TaskQueryFilter filter, CancellationToken ct = default) => ValueTask.FromResult<IReadOnlyList<TaskRecord>>([]);
        public ValueTask<IReadOnlyList<StoredResultRecord>> QueryResultsAsync(ResultQueryFilter filter, CancellationToken ct = default) => ValueTask.FromResult<IReadOnlyList<StoredResultRecord>>([]);
        public ValueTask<IReadOnlyList<AttemptRecord>> QueryAttemptsAsync(GlobalTaskId taskId, CancellationToken ct = default) => ValueTask.FromResult<IReadOnlyList<AttemptRecord>>([]);
        public ValueTask<IReadOnlyList<StoredCheckpointRecord>> QueryCheckpointsAsync(GlobalTaskId taskId, CancellationToken ct = default) => ValueTask.FromResult<IReadOnlyList<StoredCheckpointRecord>>([]);
        public ValueTask<IReadOnlyList<OutboxMessage>> QueryOutboxAsync(RunId runId, int limit = 100, CancellationToken ct = default) => ValueTask.FromResult<IReadOnlyList<OutboxMessage>>([]);
        public ValueTask<ReplayTaskResult> ReplayTaskAsync(GlobalTaskId taskId, int additionalAttempts = 1, string? auditReason = null, CancellationToken ct = default) => throw new NotSupportedException();
    }
}
