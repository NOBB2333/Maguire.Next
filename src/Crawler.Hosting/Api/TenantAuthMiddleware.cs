using System.Diagnostics;
using System.Text.Json;
using Crawler.Abstractions.ControlPlane;
using Crawler.Hosting.ControlPlane;
using Crawler.Runtime.Observability;
using Grpc.AspNetCore.Server;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Mvc;

namespace Crawler.Hosting.Api;

/// <summary>
/// ASP.NET Core HTTP ingress guard authenticating callers into <see cref="TenantPrincipal"/>, recording low-cardinality
/// control-plane metrics, and converting control-plane exceptions into sanitized RFC 9457 <c>ProblemDetails</c>.
/// Note: This is standard ASP.NET Core HTTP ingress authentication/error formatting — NEVER a Spider business middleware chain!
/// </summary>
public sealed class TenantAuthMiddleware
{
    /// <summary><see cref="HttpContext.Items"/> key storing the authenticated <see cref="TenantPrincipal"/>.</summary>
    public const string PrincipalItemKey = "Crawler.TenantPrincipal";

    private static readonly TenantPrincipal LocalUnauthenticatedPrincipal = new(
        "default",
        "local-unauthenticated",
        new HashSet<string>(StringComparer.OrdinalIgnoreCase) { "*" },
        IsOperator: true);

    private readonly RequestDelegate _next;

    /// <summary>Initializes <see cref="TenantAuthMiddleware"/>.</summary>
    public TenantAuthMiddleware(RequestDelegate next)
    {
        ArgumentNullException.ThrowIfNull(next);
        _next = next;
    }

    /// <summary>Processes an HTTP request enforcing authentication and sanitized RFC 9457 ProblemDetails error formatting.</summary>
    public async Task InvokeAsync(
        HttpContext context,
        ITenantAuthenticator authenticator,
        ControlPlaneOptions options,
        ControlPlaneMetrics metrics)
    {
        ArgumentNullException.ThrowIfNull(context);
        var path = NormalizePath(context.Request.Path.Value);

        // Identify REAL routed gRPC endpoints via ASP.NET Core endpoint metadata (NEVER trust spoofable Content-Type headers; WP09-01!).
        var isGrpcEndpoint = context.GetEndpoint()?.Metadata.GetMetadata<GrpcMethodMetadata>() is not null;
        if (isGrpcEndpoint)
        {
            // Real gRPC authenticates inside GrpcControlService (Unauthenticated/PermissionDenied) and records accurate
            // gRPC status metrics inside ControlPlaneGrpcMetricsInterceptor (WP09-12).
            await _next(context).ConfigureAwait(false);
            return;
        }

        var isSse = path.EndsWith("/events", StringComparison.OrdinalIgnoreCase) &&
                    HttpMethods.IsGet(context.Request.Method);
        var metricKind = isSse ? "sse" : "rest";
        var sw = Stopwatch.StartNew();

        try
        {
            var isPublicEndpoint = IsPublicEndpoint(path);

            if (!options.EnableAuthentication)
            {
                context.Items[PrincipalItemKey] = LocalUnauthenticatedPrincipal;
            }
            else if (RequiresAuthentication(path))
            {
                var authHeader = context.Request.Headers.Authorization.FirstOrDefault();
                var apiKeyHeader = context.Request.Headers["X-Api-Key"].FirstOrDefault();

                var principal = await authenticator
                    .AuthenticateAsync(authHeader, apiKeyHeader, context.RequestAborted)
                    .ConfigureAwait(false);

                if (principal is null)
                {
                    await WriteProblemDetailsAsync(
                        context,
                        StatusCodes.Status401Unauthorized,
                        "unauthorized",
                        "Unauthorized",
                        "Missing or invalid authentication token.",
                        context.RequestAborted).ConfigureAwait(false);
                    sw.Stop();
                    metrics.RecordApiRequest(metricKind, context.Response.StatusCode, sw.Elapsed.TotalMilliseconds);
                    return;
                }

                if (IsOperatorOnlyEndpoint(path, context.Request.Method) && !principal.IsOperator)
                {
                    await WriteProblemDetailsAsync(
                        context,
                        StatusCodes.Status403Forbidden,
                        "forbidden",
                        "Forbidden",
                        "Operator privileges are required to access this endpoint.",
                        context.RequestAborted).ConfigureAwait(false);
                    sw.Stop();
                    metrics.RecordApiRequest(metricKind, context.Response.StatusCode, sw.Elapsed.TotalMilliseconds);
                    return;
                }

                context.Items[PrincipalItemKey] = principal;
            }
            else if (isPublicEndpoint)
            {
                // Public health / OpenAPI / capabilities endpoints remain reachable without auth; still attach principal if provided.
                var authHeader = context.Request.Headers.Authorization.FirstOrDefault();
                var apiKeyHeader = context.Request.Headers["X-Api-Key"].FirstOrDefault();
                var principal = await authenticator
                    .AuthenticateAsync(authHeader, apiKeyHeader, context.RequestAborted)
                    .ConfigureAwait(false);
                if (principal is not null)
                {
                    context.Items[PrincipalItemKey] = principal;
                }
            }

            await _next(context).ConfigureAwait(false);
        }
        catch (ControlPlaneException cpEx)
        {
            if (!context.Response.HasStarted)
            {
                await WriteProblemDetailsAsync(
                    context,
                    cpEx.StatusCode,
                    cpEx.ErrorCode,
                    cpEx.Title,
                    SensitiveDataRedactor.SanitizeErrorSummary(cpEx.Message, 512),
                    CancellationToken.None).ConfigureAwait(false);
            }
        }
        catch (OperationCanceledException) when (context.RequestAborted.IsCancellationRequested)
        {
            // Client disconnected cleanly; never treat as 500 error or cancel durable work.
        }
        catch (BadHttpRequestException badEx)
        {
            if (!context.Response.HasStarted)
            {
                await WriteProblemDetailsAsync(
                    context,
                    StatusCodes.Status400BadRequest,
                    "bad_request",
                    "Bad Request",
                    SensitiveDataRedactor.SanitizeErrorSummary(badEx.Message, 512),
                    CancellationToken.None).ConfigureAwait(false);
            }
        }
        catch (JsonException jsonEx)
        {
            if (!context.Response.HasStarted)
            {
                await WriteProblemDetailsAsync(
                    context,
                    StatusCodes.Status400BadRequest,
                    "invalid_json",
                    "Invalid JSON Payload",
                    SensitiveDataRedactor.SanitizeErrorSummary(jsonEx.Message, 512),
                    CancellationToken.None).ConfigureAwait(false);
            }
        }
#pragma warning disable CA1031 // Top-level HTTP exception boundary produces sanitized RFC 9457 ProblemDetails with zero secret/stack-trace leakage.
        catch (Exception ex)
        {
            if (!context.Response.HasStarted)
            {
                await WriteProblemDetailsAsync(
                    context,
                    StatusCodes.Status500InternalServerError,
                    "internal_error",
                    "Internal Server Error",
                    SensitiveDataRedactor.SanitizeExceptionSummary(ex, 256),
                    CancellationToken.None).ConfigureAwait(false);
            }
        }
#pragma warning restore CA1031
        finally
        {
            sw.Stop();
            metrics.RecordApiRequest(metricKind, context.Response.StatusCode, sw.Elapsed.TotalMilliseconds);
        }
    }

    /// <summary>Extracts the authenticated <see cref="TenantPrincipal"/> from <paramref name="context"/> or throws 401.</summary>
    public static TenantPrincipal GetRequiredPrincipal(HttpContext context)
    {
        if (context.Items.TryGetValue(PrincipalItemKey, out var obj) && obj is TenantPrincipal principal)
        {
            return principal;
        }

        throw new ControlPlaneUnauthorizedException();
    }

    /// <summary>Writes a sanitized RFC 9457 <c>application/problem+json</c> response.</summary>
    public static async Task WriteProblemDetailsAsync(
        HttpContext context,
        int statusCode,
        string errorCode,
        string title,
        string detail,
        CancellationToken ct)
    {
        context.Response.StatusCode = statusCode;
        context.Response.ContentType = "application/problem+json; charset=utf-8";

        var sanitizedDetail = SensitiveDataRedactor.SanitizeErrorSummary(detail, 512);
        var problem = new ProblemDetails
        {
            Type = $"https://crawler-v7.local/problems/{errorCode}",
            Title = title,
            Status = statusCode,
            Detail = sanitizedDetail,
            Instance = SensitiveDataRedactor.RedactUriString(context.Request.Path.Value),
        };
        problem.Extensions["code"] = errorCode;
        problem.Extensions["traceId"] = Activity.Current?.TraceId.ToString() ?? context.TraceIdentifier;

        await context.Response.WriteAsJsonAsync(problem, options: null, contentType: "application/problem+json; charset=utf-8", ct)
            .ConfigureAwait(false);
    }

    private static string NormalizePath(string? rawPath)
    {
        if (string.IsNullOrEmpty(rawPath))
        {
            return string.Empty;
        }

        if (rawPath.Length == 1)
        {
            return rawPath;
        }

        var trimmed = rawPath.TrimEnd('/');
        return trimmed.Length == 0 ? "/" : trimmed;
    }

    private static bool IsPublicEndpoint(string path) =>
        path.Equals("/health/live", StringComparison.OrdinalIgnoreCase) ||
        path.Equals("/health/ready", StringComparison.OrdinalIgnoreCase) ||
        path.Equals("/v1/capabilities", StringComparison.OrdinalIgnoreCase) ||
        path.Equals("/openapi/v1.json", StringComparison.OrdinalIgnoreCase);

    private static bool RequiresAuthentication(string path)
    {
        if (IsPublicEndpoint(path))
        {
            return false;
        }

        return path.StartsWith("/v1/", StringComparison.OrdinalIgnoreCase) ||
               path.Equals("/v1", StringComparison.OrdinalIgnoreCase) ||
               path.Equals("/metrics", StringComparison.OrdinalIgnoreCase);
    }

    private static bool IsOperatorOnlyEndpoint(string path, string method)
    {
        if (path.Equals("/metrics", StringComparison.OrdinalIgnoreCase))
        {
            return true;
        }

        if (path.StartsWith("/v1/workers", StringComparison.OrdinalIgnoreCase) ||
            path.StartsWith("/v1/partitions", StringComparison.OrdinalIgnoreCase))
        {
            return true;
        }

        if (path.StartsWith("/v1/resource-policies", StringComparison.OrdinalIgnoreCase) &&
            HttpMethods.IsPatch(method))
        {
            return true;
        }

        if (path.StartsWith("/v1/spiders", StringComparison.OrdinalIgnoreCase) &&
            HttpMethods.IsPost(method) &&
            !path.EndsWith("/invoke", StringComparison.OrdinalIgnoreCase))
        {
            return true;
        }

        return false;
    }
}
