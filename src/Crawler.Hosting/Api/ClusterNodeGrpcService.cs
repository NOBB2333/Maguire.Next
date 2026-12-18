using Crawler.Abstractions.ControlPlane;
using Crawler.Abstractions.Identifiers;
using Crawler.Abstractions.Ports;
using Crawler.Abstractions.StateMachines;
using Crawler.Cluster.Grpc;
using Crawler.Cluster.Grpc.V1;
using Crawler.Hosting.ControlPlane;
using Crawler.Runtime.Observability;
using Grpc.Core;

namespace Crawler.Hosting.Api;

/// <summary>
/// ASP.NET Core gRPC service exposing all 8 TECHNICAL-SPEC.md §12.4 <c>crawler.cluster.v1.ClusterNodeService</c> RPCs
/// with full authentication, operator / <c>cluster:node</c> / tenant scope authorization, and sanitized error mapping
/// (TECHNICAL-SPEC.md §13.3, WP08-01).
/// </summary>
public sealed class ClusterNodeGrpcService : ClusterNodeService.ClusterNodeServiceBase
{
    private static readonly TenantPrincipal LocalUnauthenticatedPrincipal = new(
        "default",
        "local-unauthenticated",
        new HashSet<string>(StringComparer.OrdinalIgnoreCase) { "*" },
        IsOperator: true);

    private readonly ClusterNodeRpcHandler _handler;
    private readonly ITenantAuthenticator _authenticator;
    private readonly ControlPlaneOptions _options;
    private readonly IFrontierStore _frontierStore;

    /// <summary>Initializes a <see cref="ClusterNodeGrpcService"/>.</summary>
    public ClusterNodeGrpcService(
        ClusterNodeRpcHandler handler,
        ITenantAuthenticator authenticator,
        ControlPlaneOptions options,
        IFrontierStore frontierStore)
    {
        ArgumentNullException.ThrowIfNull(handler);
        ArgumentNullException.ThrowIfNull(authenticator);
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(frontierStore);
        _handler = handler;
        _authenticator = authenticator;
        _options = options;
        _frontierStore = frontierStore;
    }

    /// <inheritdoc />
    public override Task<RegisterWorkerResponse> RegisterWorker(
        RegisterWorkerRequest request,
        ServerCallContext context) =>
        ExecuteMappedAsync(
            async ct =>
            {
                var principal = await AuthenticateAsync(context, ct).ConfigureAwait(false);
                EnsureClusterNodeAuthorized(principal);
                return await _handler.RegisterWorkerAsync(request, ct).ConfigureAwait(false);
            },
            context.CancellationToken);

    /// <inheritdoc />
    public override Task<HeartbeatResponse> Heartbeat(
        HeartbeatRequest request,
        ServerCallContext context) =>
        ExecuteMappedAsync(
            async ct =>
            {
                var principal = await AuthenticateAsync(context, ct).ConfigureAwait(false);
                EnsureClusterNodeAuthorized(principal);
                return await _handler.HeartbeatAsync(request, ct).ConfigureAwait(false);
            },
            context.CancellationToken);

    /// <inheritdoc />
    public override Task<PullTasksResponse> PullTasks(
        PullTasksRequest request,
        ServerCallContext context) =>
        ExecuteMappedAsync(
            async ct =>
            {
                var principal = await AuthenticateAsync(context, ct).ConfigureAwait(false);
                EnsureClusterNodeAuthorized(principal);
                return await _handler.PullTasksAsync(request, ct).ConfigureAwait(false);
            },
            context.CancellationToken);

    /// <inheritdoc />
    public override Task<RenewLeasesResponse> RenewLeases(
        RenewLeasesRequest request,
        ServerCallContext context) =>
        ExecuteMappedAsync(
            async ct =>
            {
                var principal = await AuthenticateAsync(context, ct).ConfigureAwait(false);
                EnsureClusterNodeAuthorized(principal);
                return await _handler.RenewLeasesAsync(request, ct).ConfigureAwait(false);
            },
            context.CancellationToken);

    /// <inheritdoc />
    public override Task<CommitBatchGrpcResponse> CommitBatch(
        CommitBatchGrpcRequest request,
        ServerCallContext context) =>
        ExecuteMappedAsync(
            async ct =>
            {
                var principal = await AuthenticateAsync(context, ct).ConfigureAwait(false);
                EnsureClusterNodeAuthorized(principal);
                return await _handler.CommitBatchAsync(request, ct).ConfigureAwait(false);
            },
            context.CancellationToken);

    /// <inheritdoc />
    public override Task<ReleaseOrDrainResponse> ReleaseOrDrain(
        ReleaseOrDrainRequest request,
        ServerCallContext context) =>
        ExecuteMappedAsync(
            async ct =>
            {
                var principal = await AuthenticateAsync(context, ct).ConfigureAwait(false);
                EnsureClusterNodeAuthorized(principal);
                return await _handler.ReleaseOrDrainAsync(request, ct).ConfigureAwait(false);
            },
            context.CancellationToken);

    /// <inheritdoc />
    public override Task WatchRun(
        WatchRunRequest request,
        IServerStreamWriter<WatchRunEvent> responseStream,
        ServerCallContext context) =>
        ExecuteMappedVoidAsync(
            async ct =>
            {
                var principal = await AuthenticateAsync(context, ct).ConfigureAwait(false);

                if (!RunId.TryParse(request.RunId, out var runId))
                {
                    throw new RpcException(new Status(StatusCode.InvalidArgument, "Invalid run_id."));
                }

                // Verify Run existence and tenant scope BEFORE emitting any stream event (WP08-01, §13.3).
                var run = await _frontierStore.GetRunAsync(runId, ct).ConfigureAwait(false)
                    ?? throw new KeyNotFoundException($"Run '{runId}' was not found.");

                if (_options.EnableAuthentication &&
                    !principal.IsOperator &&
                    (!principal.CanAccessTenant(run.TenantId.Value) || !principal.HasScope("runs:read")))
                {
                    throw new RpcException(new Status(
                        StatusCode.PermissionDenied,
                        "Access denied for target run tenant or missing 'runs:read' scope."));
                }

                await _handler.WatchRunAsync(
                    request,
                    async (evt, token) => await responseStream.WriteAsync(evt, token).ConfigureAwait(false),
                    ct).ConfigureAwait(false);
            },
            context.CancellationToken);

    /// <inheritdoc />
    public override Task<CheckPluginResponse> CheckPlugin(
        CheckPluginRequest request,
        ServerCallContext context) =>
        ExecuteMappedAsync(
            async ct =>
            {
                var principal = await AuthenticateAsync(context, ct).ConfigureAwait(false);
                EnsureClusterNodeAuthorized(principal);
                return await _handler.CheckPluginAsync(request, ct).ConfigureAwait(false);
            },
            context.CancellationToken);

    private async ValueTask<TenantPrincipal> AuthenticateAsync(ServerCallContext context, CancellationToken ct)
    {
        if (!_options.EnableAuthentication)
        {
            return LocalUnauthenticatedPrincipal;
        }

        var authHeader = GetMetadataValue(context.RequestHeaders, "authorization");
        var apiKeyHeader = GetMetadataValue(context.RequestHeaders, "x-api-key");
        var principal = await _authenticator.AuthenticateAsync(authHeader, apiKeyHeader, ct).ConfigureAwait(false);
        return principal ?? throw new RpcException(new Status(
            StatusCode.Unauthenticated,
            "Missing or invalid authentication token."));
    }

    private void EnsureClusterNodeAuthorized(TenantPrincipal principal)
    {
        if (!_options.EnableAuthentication)
        {
            return;
        }

        if (!principal.IsOperator && !principal.HasScope("cluster:node"))
        {
            throw new RpcException(new Status(
                StatusCode.PermissionDenied,
                "Cluster node control RPC requires operator privilege or 'cluster:node' scope."));
        }
    }

    private static string? GetMetadataValue(Metadata headers, string key)
    {
        foreach (var entry in headers)
        {
            if (string.Equals(entry.Key, key, StringComparison.OrdinalIgnoreCase))
            {
                return entry.Value;
            }
        }

        return null;
    }

    private static async Task<T> ExecuteMappedAsync<T>(Func<CancellationToken, Task<T>> action, CancellationToken ct)
    {
        try
        {
            return await action(ct).ConfigureAwait(false);
        }
        catch (RpcException ex)
        {
            throw new RpcException(
                new Status(ex.StatusCode, SensitiveDataRedactor.SanitizeErrorSummary(ex.Status.Detail)),
                ex.Trailers);
        }
        catch (KeyNotFoundException ex)
        {
            throw new RpcException(new Status(StatusCode.NotFound, SensitiveDataRedactor.SanitizeErrorSummary(ex.Message)));
        }
        catch (UnauthorizedAccessException ex)
        {
            throw new RpcException(new Status(StatusCode.PermissionDenied, SensitiveDataRedactor.SanitizeErrorSummary(ex.Message)));
        }
        catch (ArgumentException ex)
        {
            throw new RpcException(new Status(StatusCode.InvalidArgument, SensitiveDataRedactor.SanitizeErrorSummary(ex.Message)));
        }
        catch (InvalidStateTransitionException ex)
        {
            throw new RpcException(new Status(StatusCode.FailedPrecondition, SensitiveDataRedactor.SanitizeErrorSummary(ex.Message)));
        }
        catch (InvalidOperationException ex)
        {
            throw new RpcException(new Status(StatusCode.FailedPrecondition, SensitiveDataRedactor.SanitizeErrorSummary(ex.Message)));
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            throw new RpcException(new Status(StatusCode.Cancelled, "Request cancelled."));
        }
        catch (Exception ex)
        {
            throw new RpcException(new Status(StatusCode.Internal, SensitiveDataRedactor.SanitizeExceptionSummary(ex)));
        }
    }

    private static async Task ExecuteMappedVoidAsync(Func<CancellationToken, Task> action, CancellationToken ct)
    {
        _ = await ExecuteMappedAsync(
            async token =>
            {
                await action(token).ConfigureAwait(false);
                return 0;
            },
            ct).ConfigureAwait(false);
    }
}
