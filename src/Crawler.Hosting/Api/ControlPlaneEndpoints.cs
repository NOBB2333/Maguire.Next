using System.Globalization;
using System.Text;
using System.Text.Json;
using Crawler.Abstractions.ControlPlane;
using Crawler.Abstractions.Identifiers;
using Crawler.Hosting.ControlPlane;
using Crawler.Runtime.Observability;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Routing;
using Microsoft.Extensions.Hosting;

namespace Crawler.Hosting.Api;

/// <summary>
/// Maps EVERY Open Control Plane endpoint from TECHNICAL-SPEC.md §13.1, Design 07 (dev sessions),
/// Design 09 (unified invoke/runs/tasks/results/SSE), native Prometheus <c>/metrics</c>,
/// <c>/health/live</c>, <c>/health/ready</c>, and OpenAPI <c>/openapi/v1.json</c>.
/// </summary>
public static class ControlPlaneEndpoints
{
    private static readonly JsonSerializerOptions WebJson = new(JsonSerializerDefaults.Web);

    /// <summary>
    /// Registers <see cref="TenantAuthMiddleware"/>, OpenAPI, all <c>/v1/*</c> REST &amp; SSE routes,
    /// <c>/health/live</c>, <c>/health/ready</c>, and <c>/metrics</c> onto <paramref name="app"/>.
    /// </summary>
    public static WebApplication MapCrawlerControlPlane(
        this WebApplication app,
        Func<bool>? additionalReadinessProbe = null)
    {
        ArgumentNullException.ThrowIfNull(app);

        // Start MeterListener eagerly before the first request or task emits metrics.
        _ = app.Services.GetService(typeof(NativePrometheusMetricsExporter));

        // Explicit UseRouting() BEFORE TenantAuthMiddleware ensures context.GetEndpoint() is populated
        // so ONLY genuine routed gRPC endpoints delegate auth/metrics to gRPC service/interceptor (WP09-01).
        app.UseRouting();
        app.UseMiddleware<TenantAuthMiddleware>();
        app.MapOpenApi("/openapi/v1.json");
        app.MapGrpcService<GrpcControlService>();
        app.MapGrpcService<ClusterNodeGrpcService>();

        // ==================== Health, Capabilities & Native Prometheus Metrics ====================

        app.MapGet("/health/live", (ControlPlaneOptions opts) =>
            Results.Ok(new
            {
                status = "live",
                role = opts.Role.ToString().ToLowerInvariant(),
                workerId = opts.WorkerId,
            }));

        app.MapGet("/health/ready", async (
            ControlPlaneCoordinator coordinator,
            ControlPlaneOptions opts,
            IHostApplicationLifetime lifetime,
            CancellationToken ct) =>
        {
            if (lifetime.ApplicationStopping.IsCancellationRequested)
            {
                return Results.Json(
                    new { status = "not_ready", reason = "host_stopping", role = opts.Role.ToString().ToLowerInvariant() },
                    statusCode: StatusCodes.Status503ServiceUnavailable);
            }

            if (additionalReadinessProbe is not null && !additionalReadinessProbe())
            {
                return Results.Json(
                    new { status = "not_ready", reason = "store_unwritable", role = opts.Role.ToString().ToLowerInvariant() },
                    statusCode: StatusCodes.Status503ServiceUnavailable);
            }

            var dbReady = await coordinator.ProbeReadinessAsync(ct).ConfigureAwait(false);
            if (!dbReady)
            {
                return Results.Json(
                    new { status = "not_ready", reason = "storage_unhealthy", role = opts.Role.ToString().ToLowerInvariant() },
                    statusCode: StatusCodes.Status503ServiceUnavailable);
            }

            return Results.Ok(new
            {
                status = "ready",
                role = opts.Role.ToString().ToLowerInvariant(),
                storage = opts.StorageProviderName,
            });
        });

        app.MapGet("/v1/capabilities", (ControlPlaneCoordinator coordinator) =>
            Results.Ok(coordinator.GetCapabilities()));

        app.MapGet("/metrics", (HttpContext ctx, NativePrometheusMetricsExporter exporter) =>
        {
            var principal = TenantAuthMiddleware.GetRequiredPrincipal(ctx);
            if (!principal.IsOperator)
            {
                throw new ControlPlaneForbiddenException("Operator privileges are required to access /metrics.");
            }

            return Results.Text(exporter.RenderPrometheusText(), NativePrometheusMetricsExporter.PrometheusContentType);
        });

        // ==================== Spiders & Package Lifecycle ====================

        app.MapGet("/v1/spiders", async (HttpContext ctx, ControlPlaneCoordinator coordinator, CancellationToken ct) =>
        {
            var principal = TenantAuthMiddleware.GetRequiredPrincipal(ctx);
            var spiders = await coordinator.ListSpidersAsync(principal, ct).ConfigureAwait(false);
            return Results.Ok(new { items = spiders });
        });

        app.MapPost("/v1/spiders", async (HttpContext ctx, ControlPlaneCoordinator coordinator, CancellationToken ct) =>
        {
            var principal = TenantAuthMiddleware.GetRequiredPrincipal(ctx);
            var (rawBytes, dto) = await ReadJsonBodyAsync<RegisterSpiderRequestDto>(ctx, ct).ConfigureAwait(false);
            return await ExecuteIdempotentHttpAsync(
                ctx,
                coordinator,
                principal,
                "POST:/v1/spiders",
                rawBytes,
                async token =>
                {
                    var registered = await coordinator.RegisterSpiderPackageAsync(principal, dto, token).ConfigureAwait(false);
                    return (StatusCodes.Status201Created, (object)registered);
                },
                ct).ConfigureAwait(false);
        });

        app.MapGet("/v1/spiders/{id}/operations", async (string id, HttpContext ctx, ControlPlaneCoordinator coordinator, CancellationToken ct) =>
        {
            var principal = TenantAuthMiddleware.GetRequiredPrincipal(ctx);
            var ops = await coordinator.GetSpiderOperationsAsync(principal, id, ct).ConfigureAwait(false);
            return Results.Ok(ops);
        });

        app.MapPost("/v1/spiders/{id}/versions/{version}/activate", async (
            string id,
            string version,
            HttpContext ctx,
            ControlPlaneCoordinator coordinator,
            CancellationToken ct) =>
        {
            var principal = TenantAuthMiddleware.GetRequiredPrincipal(ctx);
            var (rawBytes, dto) = await ReadOptionalJsonBodyAsync<ActivateVersionRequestDto>(ctx, ct).ConfigureAwait(false);
            return await ExecuteIdempotentHttpAsync(
                ctx,
                coordinator,
                principal,
                $"POST:/v1/spiders/{id}/versions/{version}/activate",
                rawBytes,
                async token =>
                {
                    var op = await coordinator.ActivateSpiderVersionAsync(principal, id, version, dto, token).ConfigureAwait(false);
                    return (StatusCodes.Status202Accepted, (object)op);
                },
                ct).ConfigureAwait(false);
        });

        app.MapPost("/v1/spiders/{id}/versions/{version}/drain", async (
            string id,
            string version,
            HttpContext ctx,
            ControlPlaneCoordinator coordinator,
            CancellationToken ct) =>
        {
            var principal = TenantAuthMiddleware.GetRequiredPrincipal(ctx);
            var (rawBytes, dto) = await ReadOptionalJsonBodyAsync<ActivateVersionRequestDto>(ctx, ct).ConfigureAwait(false);
            return await ExecuteIdempotentHttpAsync(
                ctx,
                coordinator,
                principal,
                $"POST:/v1/spiders/{id}/versions/{version}/drain",
                rawBytes,
                async token =>
                {
                    var op = await coordinator.DrainSpiderVersionAsync(principal, id, version, dto?.ContentHash, token).ConfigureAwait(false);
                    return (StatusCodes.Status202Accepted, (object)op);
                },
                ct).ConfigureAwait(false);
        });

        app.MapPost("/v1/spiders/{id}/versions/{version}/unload", async (
            string id,
            string version,
            HttpContext ctx,
            ControlPlaneCoordinator coordinator,
            CancellationToken ct) =>
        {
            var principal = TenantAuthMiddleware.GetRequiredPrincipal(ctx);
            var (rawBytes, dto) = await ReadOptionalJsonBodyAsync<UnloadVersionRequestDto>(ctx, ct).ConfigureAwait(false);
            return await ExecuteIdempotentHttpAsync(
                ctx,
                coordinator,
                principal,
                $"POST:/v1/spiders/{id}/versions/{version}/unload",
                rawBytes,
                async token =>
                {
                    var op = await coordinator.UnloadSpiderVersionAsync(principal, id, version, dto, token).ConfigureAwait(false);
                    return (StatusCodes.Status202Accepted, (object)op);
                },
                ct).ConfigureAwait(false);
        });

        // ==================== Unified Ad-Hoc Operation Invoke & Invocations ====================

        app.MapPost("/v1/spiders/{id}/operations/{operation}/invoke", async (
            string id,
            string operation,
            HttpContext ctx,
            ControlPlaneCoordinator coordinator) =>
        {
            var principal = TenantAuthMiddleware.GetRequiredPrincipal(ctx);
            var (rawBytes, dto) = await ReadOptionalJsonBodyAsync<InvokeOperationRequestDto>(ctx, ctx.RequestAborted)
                .ConfigureAwait(false);
            var requestDto = dto ?? new InvokeOperationRequestDto();
            var idemKey = ctx.Request.Headers["Idempotency-Key"].FirstOrDefault();

            var (statusCode, responseDto, wasReplay) = await coordinator.InvokeOperationIdempotentAsync(
                principal,
                $"POST:/v1/spiders/{id}/operations/{operation}/invoke",
                idemKey,
                rawBytes,
                id,
                operation,
                requestDto,
                ctx.RequestAborted).ConfigureAwait(false);

            if (wasReplay)
            {
                ctx.Response.Headers["X-Idempotency-Replayed"] = "true";
            }

            if (!string.IsNullOrWhiteSpace(responseDto.PollUrl))
            {
                ctx.Response.Headers.Location = responseDto.PollUrl;
            }

            var responseJson = JsonSerializer.Serialize(responseDto, WebJson);
            return Results.Text(responseJson, "application/json; charset=utf-8", statusCode: statusCode);
        });

        app.MapGet("/v1/invocations/{id}", async (
            string id,
            HttpContext ctx,
            ControlPlaneCoordinator coordinator,
            CancellationToken ct) =>
        {
            var principal = TenantAuthMiddleware.GetRequiredPrincipal(ctx);
            var inv = await coordinator.GetInvocationAsync(principal, id, ct).ConfigureAwait(false);
            return Results.Ok(inv);
        });

        // ==================== Batch Runs, Dynamic Task Ingress, Progress, Results & SSE ====================

        app.MapPost("/v1/runs", async (HttpContext ctx, ControlPlaneCoordinator coordinator, CancellationToken ct) =>
        {
            var principal = TenantAuthMiddleware.GetRequiredPrincipal(ctx);
            var (rawBytes, dto) = await ReadJsonBodyAsync<CreateRunRequestDto>(ctx, ct).ConfigureAwait(false);
            var idemKey = ctx.Request.Headers["Idempotency-Key"].FirstOrDefault();
            return await ExecuteIdempotentHttpAsync(
                ctx,
                coordinator,
                principal,
                "POST:/v1/runs",
                rawBytes,
                async token =>
                {
                    var run = await coordinator.CreateRunAsync(principal, dto, idemKey, token).ConfigureAwait(false);
                    return (StatusCodes.Status201Created, (object)run);
                },
                ct,
                resolveLocationFromJson: json => TryBuildLocation(json, "runId", "/v1/runs/")).ConfigureAwait(false);
        });

        app.MapGet("/v1/runs/{id}", async (string id, HttpContext ctx, ControlPlaneCoordinator coordinator, CancellationToken ct) =>
        {
            var principal = TenantAuthMiddleware.GetRequiredPrincipal(ctx);
            var run = await coordinator.GetRunAsync(principal, id, ct).ConfigureAwait(false);
            return Results.Ok(run);
        });

        app.MapGet("/v1/runs/{id}/progress", async (string id, HttpContext ctx, ControlPlaneCoordinator coordinator, CancellationToken ct) =>
        {
            var principal = TenantAuthMiddleware.GetRequiredPrincipal(ctx);
            var progress = await coordinator.GetRunProgressAsync(principal, id, ct).ConfigureAwait(false);
            return Results.Ok(progress);
        });

        app.MapPost("/v1/runs/{id}/tasks", async (string id, HttpContext ctx, ControlPlaneCoordinator coordinator, CancellationToken ct) =>
        {
            var principal = TenantAuthMiddleware.GetRequiredPrincipal(ctx);
            var (rawBytes, dto) = await ReadOptionalJsonBodyAsync<SubmitRunTasksRequestDto>(ctx, ct).ConfigureAwait(false);
            var effective = dto ?? new SubmitRunTasksRequestDto();
            return await ExecuteIdempotentHttpAsync(
                ctx,
                coordinator,
                principal,
                $"POST:/v1/runs/{id}/tasks",
                rawBytes,
                async token =>
                {
                    var resp = await coordinator.SubmitRunTasksAsync(principal, id, effective, token).ConfigureAwait(false);
                    return (StatusCodes.Status200OK, (object)resp);
                },
                ct).ConfigureAwait(false);
        });

        app.MapGet("/v1/runs/{id}/tasks", async (
            string id,
            string? businessKey,
            string? sourceId,
            string? operation,
            string? state,
            string? cursor,
            int? limit,
            HttpContext ctx,
            ControlPlaneCoordinator coordinator,
            CancellationToken ct) =>
        {
            var principal = TenantAuthMiddleware.GetRequiredPrincipal(ctx);
            var page = await coordinator.QueryRunTasksAsync(
                principal,
                id,
                businessKey,
                sourceId,
                operation,
                state,
                cursor,
                limit ?? 100,
                ct).ConfigureAwait(false);
            return Results.Ok(page);
        });

        app.MapGet("/v1/runs/{id}/results", async (
            string id,
            string? taskId,
            string? businessKey,
            string? sourceId,
            string? operation,
            string? cursor,
            int? limit,
            HttpContext ctx,
            ControlPlaneCoordinator coordinator,
            CancellationToken ct) =>
        {
            var principal = TenantAuthMiddleware.GetRequiredPrincipal(ctx);
            var page = await coordinator.QueryRunResultsAsync(
                principal,
                id,
                taskId,
                businessKey,
                sourceId,
                operation,
                cursor,
                limit ?? 100,
                ct).ConfigureAwait(false);
            return Results.Ok(page);
        });

        app.MapGet("/v1/results/{id}", async (string id, HttpContext ctx, ControlPlaneCoordinator coordinator, CancellationToken ct) =>
        {
            var principal = TenantAuthMiddleware.GetRequiredPrincipal(ctx);
            var result = await coordinator.GetResultByIdAsync(principal, id, ct).ConfigureAwait(false);
            return Results.Ok(result);
        });

        app.MapGet("/v1/runs/{id}/events", async (
            string id,
            string? cursor,
            HttpContext ctx,
            ControlPlaneCoordinator coordinator,
            CancellationToken ct) =>
        {
            var principal = TenantAuthMiddleware.GetRequiredPrincipal(ctx);
            await StreamRunEventsSseAsync(ctx, coordinator, principal, id, cursor, ct).ConfigureAwait(false);
        });

        app.MapPost("/v1/runs/{id}/pause", async (string id, HttpContext ctx, ControlPlaneCoordinator coordinator, CancellationToken ct) =>
        {
            var principal = TenantAuthMiddleware.GetRequiredPrincipal(ctx);
            var (rawBytes, dto) = await ReadOptionalJsonBodyAsync<PauseRunRequestDto>(ctx, ct).ConfigureAwait(false);
            return await ExecuteIdempotentHttpAsync(
                ctx,
                coordinator,
                principal,
                $"POST:/v1/runs/{id}/pause",
                rawBytes,
                async token =>
                {
                    var op = await coordinator.PauseRunAsync(principal, id, dto, token).ConfigureAwait(false);
                    var code = string.Equals(op.State, nameof(ControlOperationState.Completed), StringComparison.Ordinal)
                        ? StatusCodes.Status200OK
                        : StatusCodes.Status202Accepted;
                    return (code, (object)op);
                },
                ct).ConfigureAwait(false);
        });

        app.MapPost("/v1/runs/{id}/resume", async (string id, HttpContext ctx, ControlPlaneCoordinator coordinator, CancellationToken ct) =>
        {
            var principal = TenantAuthMiddleware.GetRequiredPrincipal(ctx);
            var (rawBytes, dto) = await ReadOptionalJsonBodyAsync<RevisionControlRequestDto>(ctx, ct).ConfigureAwait(false);
            return await ExecuteIdempotentHttpAsync(
                ctx,
                coordinator,
                principal,
                $"POST:/v1/runs/{id}/resume",
                rawBytes,
                async token =>
                {
                    var op = await coordinator.ResumeRunAsync(principal, id, dto, token).ConfigureAwait(false);
                    return (StatusCodes.Status200OK, (object)op);
                },
                ct).ConfigureAwait(false);
        });

        app.MapPost("/v1/runs/{id}/cancel", async (string id, HttpContext ctx, ControlPlaneCoordinator coordinator, CancellationToken ct) =>
        {
            var principal = TenantAuthMiddleware.GetRequiredPrincipal(ctx);
            var (rawBytes, dto) = await ReadOptionalJsonBodyAsync<RevisionControlRequestDto>(ctx, ct).ConfigureAwait(false);
            return await ExecuteIdempotentHttpAsync(
                ctx,
                coordinator,
                principal,
                $"POST:/v1/runs/{id}/cancel",
                rawBytes,
                async token =>
                {
                    var op = await coordinator.CancelRunAsync(principal, id, dto, token).ConfigureAwait(false);
                    return (StatusCodes.Status202Accepted, (object)op);
                },
                ct).ConfigureAwait(false);
        });

        // ==================== Task Attempts & Replay ====================

        app.MapGet("/v1/tasks/{id}/attempts", async (string id, HttpContext ctx, ControlPlaneCoordinator coordinator, CancellationToken ct) =>
        {
            var principal = TenantAuthMiddleware.GetRequiredPrincipal(ctx);
            var attempts = await coordinator.GetTaskAttemptsAsync(principal, id, ct).ConfigureAwait(false);
            return Results.Ok(new { taskId = id, items = attempts });
        });

        app.MapPost("/v1/tasks/{id}/replay", async (string id, HttpContext ctx, ControlPlaneCoordinator coordinator, CancellationToken ct) =>
        {
            var principal = TenantAuthMiddleware.GetRequiredPrincipal(ctx);
            var (rawBytes, dto) = await ReadOptionalJsonBodyAsync<ReplayTaskRequestDto>(ctx, ct).ConfigureAwait(false);
            return await ExecuteIdempotentHttpAsync(
                ctx,
                coordinator,
                principal,
                $"POST:/v1/tasks/{id}/replay",
                rawBytes,
                async token =>
                {
                    var replay = await coordinator.ReplayTaskAsync(principal, id, dto, token).ConfigureAwait(false);
                    return (StatusCodes.Status200OK, (object)replay);
                },
                ct).ConfigureAwait(false);
        });

        // ==================== Resource Policies ====================

        app.MapGet("/v1/resource-policies/{scope}/{*id}", async (
            string scope,
            string id,
            HttpContext ctx,
            ControlPlaneCoordinator coordinator,
            CancellationToken ct) =>
        {
            var principal = TenantAuthMiddleware.GetRequiredPrincipal(ctx);
            var decodedId = Uri.UnescapeDataString(id);
            var policies = await coordinator.GetResourcePoliciesAsync(principal, scope, decodedId, ct).ConfigureAwait(false);
            return Results.Ok(policies);
        });

        app.MapPatch("/v1/resource-policies/{scope}/{*id}", async (
            string scope,
            string id,
            HttpContext ctx,
            ControlPlaneCoordinator coordinator,
            CancellationToken ct) =>
        {
            var principal = TenantAuthMiddleware.GetRequiredPrincipal(ctx);
            var decodedId = Uri.UnescapeDataString(id);
            var (rawBytes, dto) = await ReadJsonBodyAsync<PatchResourcePolicyRequestDto>(ctx, ct).ConfigureAwait(false);
            return await ExecuteIdempotentHttpAsync(
                ctx,
                coordinator,
                principal,
                $"PATCH:/v1/resource-policies/{scope}/{decodedId}",
                rawBytes,
                async token =>
                {
                    var updated = await coordinator.PatchResourcePolicyAsync(principal, scope, decodedId, dto, token)
                        .ConfigureAwait(false);
                    return (StatusCodes.Status200OK, (object)updated);
                },
                ct).ConfigureAwait(false);
        });

        // ==================== Plans ====================

        app.MapPost("/v1/plans", async (HttpContext ctx, ControlPlaneCoordinator coordinator, CancellationToken ct) =>
        {
            var principal = TenantAuthMiddleware.GetRequiredPrincipal(ctx);
            var (rawBytes, dto) = await ReadJsonBodyAsync<CreatePlanRequestDto>(ctx, ct).ConfigureAwait(false);
            return await ExecuteIdempotentHttpAsync(
                ctx,
                coordinator,
                principal,
                "POST:/v1/plans",
                rawBytes,
                async token =>
                {
                    var plan = await coordinator.CreatePlanAsync(principal, dto, token).ConfigureAwait(false);
                    return (StatusCodes.Status201Created, (object)plan);
                },
                ct,
                resolveLocationFromJson: json => TryBuildLocation(json, "planId", "/v1/plans/")).ConfigureAwait(false);
        });

        app.MapGet("/v1/plans/{id}", async (string id, HttpContext ctx, ControlPlaneCoordinator coordinator, CancellationToken ct) =>
        {
            var principal = TenantAuthMiddleware.GetRequiredPrincipal(ctx);
            var plan = await coordinator.GetPlanAsync(principal, id, ct).ConfigureAwait(false);
            return Results.Ok(plan);
        });

        app.MapPatch("/v1/plans/{id}", async (string id, HttpContext ctx, ControlPlaneCoordinator coordinator, CancellationToken ct) =>
        {
            var principal = TenantAuthMiddleware.GetRequiredPrincipal(ctx);
            var (rawBytes, dto) = await ReadJsonBodyAsync<PatchPlanRequestDto>(ctx, ct).ConfigureAwait(false);
            return await ExecuteIdempotentHttpAsync(
                ctx,
                coordinator,
                principal,
                $"PATCH:/v1/plans/{id}",
                rawBytes,
                async token =>
                {
                    var updated = await coordinator.PatchPlanAsync(principal, id, dto, token).ConfigureAwait(false);
                    return (StatusCodes.Status200OK, (object)updated);
                },
                ct).ConfigureAwait(false);
        });

        // ==================== Workers, Partitions, Control Operations ====================

        app.MapGet("/v1/workers", async (HttpContext ctx, ControlPlaneCoordinator coordinator, CancellationToken ct) =>
        {
            var principal = TenantAuthMiddleware.GetRequiredPrincipal(ctx);
            var workers = await coordinator.ListWorkersAsync(principal, ct).ConfigureAwait(false);
            return Results.Ok(new { items = workers });
        });

        app.MapPost("/v1/workers/{id}/drain", async (string id, HttpContext ctx, ControlPlaneCoordinator coordinator, CancellationToken ct) =>
        {
            var principal = TenantAuthMiddleware.GetRequiredPrincipal(ctx);
            var (rawBytes, _) = await ReadOptionalJsonBodyAsync<JsonElement>(ctx, ct).ConfigureAwait(false);
            return await ExecuteIdempotentHttpAsync(
                ctx,
                coordinator,
                principal,
                $"POST:/v1/workers/{id}/drain",
                rawBytes,
                async token =>
                {
                    var op = await coordinator.DrainWorkerAsync(principal, id, token).ConfigureAwait(false);
                    return (StatusCodes.Status200OK, (object)op);
                },
                ct).ConfigureAwait(false);
        });

        app.MapGet("/v1/partitions", async (HttpContext ctx, ControlPlaneCoordinator coordinator, CancellationToken ct) =>
        {
            var principal = TenantAuthMiddleware.GetRequiredPrincipal(ctx);
            var parts = await coordinator.ListPartitionsAsync(principal, ct).ConfigureAwait(false);
            return Results.Ok(new { items = parts });
        });

        app.MapGet("/v1/operations/{id}", async (string id, HttpContext ctx, ControlPlaneCoordinator coordinator, CancellationToken ct) =>
        {
            var principal = TenantAuthMiddleware.GetRequiredPrincipal(ctx);
            var op = await coordinator.GetControlOperationAsync(principal, id, ct).ConfigureAwait(false);
            return Results.Ok(op);
        });

        // ==================== Subscriptions & Deliveries ====================

        app.MapPost("/v1/subscriptions", async (HttpContext ctx, ControlPlaneCoordinator coordinator, CancellationToken ct) =>
        {
            var principal = TenantAuthMiddleware.GetRequiredPrincipal(ctx);
            var (rawBytes, dto) = await ReadJsonBodyAsync<CreateSubscriptionRequestDto>(ctx, ct).ConfigureAwait(false);
            return await ExecuteIdempotentHttpAsync(
                ctx,
                coordinator,
                principal,
                "POST:/v1/subscriptions",
                rawBytes,
                async token =>
                {
                    var sub = await coordinator.CreateSubscriptionAsync(principal, dto, token).ConfigureAwait(false);
                    return (StatusCodes.Status201Created, (object)sub);
                },
                ct,
                resolveLocationFromJson: json =>
                {
                    var idVal = TryExtractJsonString(json, "subscriptionId");
                    return string.IsNullOrWhiteSpace(idVal) ? null : $"/v1/subscriptions/{idVal}/deliveries";
                }).ConfigureAwait(false);
        });

        app.MapGet("/v1/subscriptions/{id}/deliveries", async (
            string id,
            string? cursor,
            int? limit,
            HttpContext ctx,
            ControlPlaneCoordinator coordinator,
            CancellationToken ct) =>
        {
            var principal = TenantAuthMiddleware.GetRequiredPrincipal(ctx);
            var page = await coordinator.QuerySubscriptionDeliveriesAsync(principal, id, cursor, limit ?? 100, ct)
                .ConfigureAwait(false);
            return Results.Ok(page);
        });

        // ==================== D07 Isolated Development Sessions ====================

        app.MapPost("/v1/dev/sessions", async (HttpContext ctx, ControlPlaneCoordinator coordinator, CancellationToken ct) =>
        {
            var principal = TenantAuthMiddleware.GetRequiredPrincipal(ctx);
            var (_, dto) = await ReadOptionalJsonBodyAsync<CreateDevSessionRequestDto>(ctx, ct).ConfigureAwait(false);
            var session = await coordinator.CreateDevSessionAsync(principal, dto, ct).ConfigureAwait(false);
            ctx.Response.Headers.Location = $"/v1/dev/sessions/{session.SessionId}";
            return Results.Json(session, statusCode: StatusCodes.Status201Created);
        });

        app.MapGet("/v1/dev/sessions/{id}", async (string id, HttpContext ctx, ControlPlaneCoordinator coordinator, CancellationToken ct) =>
        {
            var principal = TenantAuthMiddleware.GetRequiredPrincipal(ctx);
            var session = await coordinator.GetDevSessionAsync(principal, id, ct).ConfigureAwait(false);
            return Results.Ok(session);
        });

        app.MapDelete("/v1/dev/sessions/{id}", async (string id, HttpContext ctx, ControlPlaneCoordinator coordinator, CancellationToken ct) =>
        {
            var principal = TenantAuthMiddleware.GetRequiredPrincipal(ctx);
            await coordinator.CloseDevSessionAsync(principal, id, ct).ConfigureAwait(false);
            return Results.NoContent();
        });

        app.MapPost("/v1/dev/sessions/{id}/packages", async (string id, HttpContext ctx, ControlPlaneCoordinator coordinator, CancellationToken ct) =>
        {
            var principal = TenantAuthMiddleware.GetRequiredPrincipal(ctx);
            var contentType = ctx.Request.ContentType ?? string.Empty;
            DevPackageUploadResponseDto response;
            if (contentType.Contains("application/json", StringComparison.OrdinalIgnoreCase))
            {
                var (_, dto) = await ReadJsonBodyAsync<StageDevPackagePathRequestDto>(ctx, ct).ConfigureAwait(false);
                response = await coordinator.StageDevPackageAsync(principal, id, zipStream: null, dto.PackagePath, ct)
                    .ConfigureAwait(false);
            }
            else
            {
                response = await coordinator.StageDevPackageAsync(principal, id, ctx.Request.Body, localPackagePath: null, ct)
                    .ConfigureAwait(false);
            }

            return Results.Json(
                response,
                statusCode: response.Succeeded ? StatusCodes.Status200OK : StatusCodes.Status422UnprocessableEntity);
        });

        app.MapPost("/v1/dev/sessions/{id}/invoke", async (string id, HttpContext ctx, ControlPlaneCoordinator coordinator, CancellationToken ct) =>
        {
            var principal = TenantAuthMiddleware.GetRequiredPrincipal(ctx);
            var (_, dto) = await ReadJsonBodyAsync<DevInvokeRequestDto>(ctx, ct).ConfigureAwait(false);
            var result = await coordinator.InvokeDevSessionAsync(principal, id, dto, ct).ConfigureAwait(false);
            return Results.Ok(result);
        });

        return app;
    }

    private static async Task StreamRunEventsSseAsync(
        HttpContext ctx,
        ControlPlaneCoordinator coordinator,
        TenantPrincipal principal,
        string runIdRaw,
        string? cursorQuery,
        CancellationToken ct)
    {
        var lastEventIdRaw = ctx.Request.Headers["Last-Event-ID"].FirstOrDefault();
        var effectiveCursorRaw = !string.IsNullOrWhiteSpace(lastEventIdRaw) ? lastEventIdRaw : cursorQuery;

        long cursorSeq = 0;
        if (!string.IsNullOrWhiteSpace(effectiveCursorRaw))
        {
            if (!long.TryParse(effectiveCursorRaw.Trim(), NumberStyles.Integer, CultureInfo.InvariantCulture, out cursorSeq) || cursorSeq < 0)
            {
                throw new ControlPlaneValidationException($"Invalid SSE cursor/Last-Event-ID '{effectiveCursorRaw}'.");
            }
        }

        // Subscribe to ref-counted Run signal BEFORE initial read (disposed unconditionally on exit or error -> zero leak; WP09-08).
        using var subscription = RunId.TryParse(runIdRaw, out var parsedRunId)
            ? coordinator.EventHub.SubscribeRunEvents(parsedRunId)
            : null;

        const int pageLimit = 200;
        // Authorize BEFORE switching response to text/event-stream so 401/403/404 return clean ProblemDetails!
        var (run, progress, initialPage) = await coordinator
            .ReadRunEventsAuthorizedAsync(principal, runIdRaw, cursorSeq, limit: pageLimit, ct)
            .ConfigureAwait(false);

        ctx.Response.StatusCode = StatusCodes.Status200OK;
        ctx.Response.ContentType = "text/event-stream; charset=utf-8";
        ctx.Response.Headers.CacheControl = "no-cache, no-store";
        ctx.Response.Headers["X-Accel-Buffering"] = "no";
        await ctx.Response.StartAsync(ct).ConfigureAwait(false);

        // 1. Check retention horizon: emit resync_required if requested cursor expired!
        if (initialPage.ResyncRequired)
        {
            var resyncJson = JsonSerializer.Serialize(new
            {
                runId = run.RunId.Value,
                requestedCursor = cursorSeq,
                earliestAvailableSeq = initialPage.EarliestAvailableSeq,
                latestSeq = initialPage.LatestSeq,
                reason = "cursor_expired_beyond_retention_horizon",
            }, WebJson);
            await WriteSseEventAsync(ctx.Response, eventId: null, "resync_required", resyncJson, ct).ConfigureAwait(false);
            cursorSeq = initialPage.LatestSeq;
        }

        // 2. Always send authoritative snapshot event first WITHOUT an 'id:' line so W3C EventSource NEVER advances
        //    Last-Event-ID past unread delta events if the connection drops right after snapshot (WP09-09)!
        var snapshotJson = JsonSerializer.Serialize(new
        {
            runId = run.RunId.Value,
            state = run.State.ToString(),
            revision = run.Revision.Value,
            latestEventSeq = initialPage.LatestSeq,
            progress = new
            {
                discovered = progress.Discovered,
                admitted = progress.Admitted,
                duplicate = progress.Duplicate,
                ready = progress.Ready,
                leased = progress.Leased,
                active = progress.Active,
                retryWait = progress.RetryWait,
                succeeded = progress.Succeeded,
                dead = progress.Dead,
                cancelled = progress.Cancelled,
                allProducersSealed = progress.AllProducersSealed,
            },
        }, WebJson);
        await WriteSseEventAsync(
            ctx.Response,
            eventId: null,
            "snapshot",
            snapshotJson,
            ct).ConfigureAwait(false);

        // 3. Drain ALL buffered catch-up delta pages strictly after cursorSeq, emitting 'id: <eventSeq>' ONLY on deltas (WP09-09).
        var lastSentSeq = cursorSeq;
        var catchUpPage = initialPage;
        while (!ct.IsCancellationRequested && catchUpPage.Events.Count > 0)
        {
            foreach (var evt in catchUpPage.Events)
            {
                await WriteSseDeltaAsync(ctx.Response, evt, ct).ConfigureAwait(false);
                lastSentSeq = evt.EventSeq;
            }

            if (catchUpPage.Events.Count < pageLimit)
            {
                break;
            }

            var (_, _, morePage) = await coordinator
                .ReadRunEventsAuthorizedAsync(principal, runIdRaw, lastSentSeq, limit: pageLimit, ct)
                .ConfigureAwait(false);
            if (morePage.ResyncRequired)
            {
                var resyncJson = JsonSerializer.Serialize(new
                {
                    runId = run.RunId.Value,
                    requestedCursor = lastSentSeq,
                    earliestAvailableSeq = morePage.EarliestAvailableSeq,
                    latestSeq = morePage.LatestSeq,
                }, WebJson);
                await WriteSseEventAsync(ctx.Response, null, "resync_required", resyncJson, ct).ConfigureAwait(false);
                lastSentSeq = morePage.LatestSeq;
                break;
            }

            catchUpPage = morePage;
        }

        // 4. Stream live deltas + periodic heartbeats until client disconnects.
        // Uses short bounded wait slice so both in-process signals (<1ms) and cross-process DB writes (<=200ms) arrive promptly.
        var heartbeatInterval = coordinator.Options.SseHeartbeatInterval;
        var pollSlice = heartbeatInterval < TimeSpan.FromMilliseconds(200)
            ? heartbeatInterval
            : TimeSpan.FromMilliseconds(200);
        var lastActivityUtc = DateTimeOffset.UtcNow;

        while (!ct.IsCancellationRequested)
        {
            try
            {
                if (subscription is not null)
                {
                    _ = await ControlPlaneEventHub
                        .WaitForRunEventAsync(subscription, lastSentSeq, pollSlice, ct)
                        .ConfigureAwait(false);
                }
                else
                {
                    await Task.Delay(pollSlice, ct).ConfigureAwait(false);
                }

                var sentAny = false;
                while (!ct.IsCancellationRequested)
                {
                    var (_, _, nextPage) = await coordinator
                        .ReadRunEventsAuthorizedAsync(principal, runIdRaw, lastSentSeq, limit: pageLimit, ct)
                        .ConfigureAwait(false);

                    if (nextPage.ResyncRequired)
                    {
                        var resyncJson = JsonSerializer.Serialize(new
                        {
                            runId = run.RunId.Value,
                            requestedCursor = lastSentSeq,
                            earliestAvailableSeq = nextPage.EarliestAvailableSeq,
                            latestSeq = nextPage.LatestSeq,
                        }, WebJson);
                        await WriteSseEventAsync(ctx.Response, null, "resync_required", resyncJson, ct).ConfigureAwait(false);
                        lastSentSeq = nextPage.LatestSeq;
                        lastActivityUtc = DateTimeOffset.UtcNow;
                        sentAny = true;
                        break;
                    }

                    if (nextPage.Events.Count == 0)
                    {
                        break;
                    }

                    foreach (var evt in nextPage.Events)
                    {
                        await WriteSseDeltaAsync(ctx.Response, evt, ct).ConfigureAwait(false);
                        lastSentSeq = evt.EventSeq;
                    }

                    sentAny = true;
                    lastActivityUtc = DateTimeOffset.UtcNow;
                    if (nextPage.Events.Count < pageLimit)
                    {
                        break;
                    }
                }

                if (!sentAny && DateTimeOffset.UtcNow - lastActivityUtc >= heartbeatInterval)
                {
                    await ctx.Response.WriteAsync(": heartbeat\n\n", Encoding.UTF8, ct).ConfigureAwait(false);
                    await ctx.Response.Body.FlushAsync(ct).ConfigureAwait(false);
                    lastActivityUtc = DateTimeOffset.UtcNow;
                }
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested)
            {
                break;
            }
        }
    }

    private static Task WriteSseDeltaAsync(HttpResponse response, RunEventRecord evt, CancellationToken ct)
    {
        var envelope = JsonSerializer.Serialize(new
        {
            eventSeq = evt.EventSeq,
            runId = evt.RunId.Value,
            eventType = evt.EventType,
            occurredAtUtc = evt.OccurredAtUtc,
            payload = ParseJsonSafe(evt.PayloadJson),
        }, WebJson);
        return WriteSseEventAsync(response, evt.EventSeq.ToString(CultureInfo.InvariantCulture), "delta", envelope, ct);
    }

    private static async Task WriteSseEventAsync(
        HttpResponse response,
        string? eventId,
        string eventName,
        string dataJson,
        CancellationToken ct)
    {
        var sb = new StringBuilder(dataJson.Length + 64);
        if (!string.IsNullOrEmpty(eventId))
        {
            sb.Append("id: ").Append(eventId).Append('\n');
        }

        sb.Append("event: ").Append(eventName).Append('\n');
        sb.Append("data: ").Append(dataJson.Replace("\r", string.Empty, StringComparison.Ordinal).Replace("\n", " ", StringComparison.Ordinal)).Append("\n\n");

        await response.WriteAsync(sb.ToString(), Encoding.UTF8, ct).ConfigureAwait(false);
        await response.Body.FlushAsync(ct).ConfigureAwait(false);
    }

    private static JsonElement ParseJsonSafe(string json)
    {
        try
        {
            using var doc = JsonDocument.Parse(json);
            return doc.RootElement.Clone();
        }
        catch (JsonException)
        {
            return JsonSerializer.SerializeToElement(json);
        }
    }

    private static async ValueTask<IResult> ExecuteIdempotentHttpAsync(
        HttpContext ctx,
        ControlPlaneCoordinator coordinator,
        TenantPrincipal principal,
        string scopeKey,
        byte[] rawBodyBytes,
        Func<CancellationToken, ValueTask<(int StatusCode, object Body)>> action,
        CancellationToken ct,
        Func<string, string?>? resolveLocationFromJson = null)
    {
        var idemKey = ctx.Request.Headers["Idempotency-Key"].FirstOrDefault();
        var (statusCode, responseJson, wasReplay) = await coordinator
            .ExecuteIdempotentAsync(principal, scopeKey, idemKey, rawBodyBytes, action, ct)
            .ConfigureAwait(false);
        if (wasReplay)
        {
            ctx.Response.Headers["X-Idempotency-Replayed"] = "true";
        }

        if (resolveLocationFromJson is not null)
        {
            var loc = resolveLocationFromJson(responseJson);
            if (!string.IsNullOrWhiteSpace(loc))
            {
                ctx.Response.Headers.Location = loc;
            }
        }

        return Results.Text(responseJson, "application/json; charset=utf-8", statusCode: statusCode);
    }

    private static string? TryBuildLocation(string json, string propertyName, string prefix)
    {
        var idVal = TryExtractJsonString(json, propertyName);
        return string.IsNullOrWhiteSpace(idVal) ? null : prefix + idVal;
    }

    private static string? TryExtractJsonString(string json, string propertyName)
    {
        try
        {
            using var doc = JsonDocument.Parse(json);
            if (doc.RootElement.TryGetProperty(propertyName, out var prop) && prop.ValueKind == JsonValueKind.String)
            {
                return prop.GetString();
            }
        }
        catch (JsonException)
        {
            // Best-effort Location header restoration.
        }

        return null;
    }

    private static async ValueTask<(byte[] RawBytes, T Value)> ReadJsonBodyAsync<T>(HttpContext ctx, CancellationToken ct)
    {
        var raw = await ReadRequestBodyBytesAsync(ctx, ct).ConfigureAwait(false);
        if (raw.Length == 0)
        {
            throw new ControlPlaneValidationException("Request body is required.");
        }

        var value = JsonSerializer.Deserialize<T>(raw, WebJson);
        if (value is null)
        {
            throw new ControlPlaneValidationException("Request JSON deserialized to null.");
        }

        return (raw, value);
    }

    private static async ValueTask<(byte[] RawBytes, T? Value)> ReadOptionalJsonBodyAsync<T>(HttpContext ctx, CancellationToken ct)
    {
        var raw = await ReadRequestBodyBytesAsync(ctx, ct).ConfigureAwait(false);
        if (raw.Length == 0)
        {
            return (raw, default);
        }

        var value = JsonSerializer.Deserialize<T>(raw, WebJson);
        return (raw, value);
    }

    private static async ValueTask<byte[]> ReadRequestBodyBytesAsync(HttpContext ctx, CancellationToken ct)
    {
        const int maxBodyBytes = 4 * 1024 * 1024;
        using var ms = new MemoryStream();
        var buffer = new byte[8192];
        var total = 0;
        while (true)
        {
            var read = await ctx.Request.Body.ReadAsync(buffer, ct).ConfigureAwait(false);
            if (read == 0)
            {
                break;
            }

            total += read;
            if (total > maxBodyBytes)
            {
                throw new ControlPlaneValidationException(
                    $"Request body exceeds maximum allowed size of {maxBodyBytes} bytes.",
                    "payload_too_large");
            }

            ms.Write(buffer, 0, read);
        }

        return ms.ToArray();
    }
}
