using Crawler.Abstractions.Cluster;
using Crawler.Abstractions.ControlPlane;
using Crawler.Abstractions.Identifiers;
using Crawler.Abstractions.Ports;
using Crawler.Abstractions.Resources;
using Crawler.Abstractions.StateMachines;
using Crawler.Cluster.Grpc;
using Crawler.Cluster.Grpc.V1;
using Crawler.Cluster.Storage;
using Crawler.Hosting.Api;
using Crawler.Hosting.ControlPlane;
using Crawler.Hosting.Plugins.Development;
using Crawler.Hosting.Plugins.Lifecycle;
using Crawler.Runtime.Execution;
using Crawler.Runtime.Observability;
using Crawler.Sdk.Registration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;

namespace Crawler.Hosting.Composition;

/// <summary>
/// Composition-root DI extensions wiring Crawler V7's Open Control Plane (REST, SSE, gRPC, OpenAPI,
/// native Prometheus <c>/metrics</c>, tenant authentication, unified worker pool, and Cronos trigger scheduler).
/// </summary>
public static class CrawlerControlPlaneServiceCollectionExtensions
{
    /// <summary>
    /// Registers the complete Open Control Plane stack on top of pre-registered persistence stores
    /// (<see cref="IFrontierStore"/>, <see cref="IControlPlaneStore"/>, <see cref="IQuotaGrantAuthority"/>,
    /// <see cref="ISchedulePlanStore"/>), vertical slice, scheduling, and plugin runtime.
    /// </summary>
    public static IServiceCollection AddCrawlerOpenControlPlane(
        this IServiceCollection services,
        Action<ControlPlaneOptions>? configure = null,
        bool startBackgroundServices = true)
    {
        ArgumentNullException.ThrowIfNull(services);

        var options = new ControlPlaneOptions();
        configure?.Invoke(options);
        options.Validate();

        services.Replace(ServiceDescriptor.Singleton(options));
        services.TryAddSingleton<ControlPlaneEventHub>();
        services.TryAddSingleton<ControlPlaneMetrics>();
        services.TryAddSingleton<ControlPlaneGrpcMetricsInterceptor>();
        services.TryAddSingleton(_ => new NativePrometheusMetricsExporter());
        services.TryAddSingleton<ITenantAuthenticator>(sp => new ApiKeyTenantAuthenticator(
            sp.GetRequiredService<ControlPlaneOptions>(),
            sp.GetService<TimeProvider>()));

        // Wire HybridSpiderTaskDispatcher so BOTH formal dynamically loaded plugins AND in-process Spiders
        // execute seamlessly through the exact same TaskExecutionEngine!
        services.Replace(ServiceDescriptor.Singleton<ISpiderTaskDispatcher>(sp => new HybridSpiderTaskDispatcher(
            sp.GetRequiredService<SpiderRegistrationRegistry>(),
            sp.GetRequiredService<ISessionStore>(),
            sp.GetService<PluginLifecycleManager>(),
            sp)));

        services.TryAddSingleton<IControlPlaneStore>(sp => new InMemoryControlPlaneStore(
            sp.GetService<IFrontierStore>(),
            sp.GetService<TimeProvider>()));

        services.TryAddSingleton<IClusterStateStore>(sp => new InMemoryClusterStateStore(
            sp.GetService<TimeProvider>()));
        services.TryAddSingleton<IClusterCoordinator>(sp => sp.GetRequiredService<IClusterStateStore>());
        services.TryAddSingleton(sp =>
        {
            var clusterStore = sp.GetRequiredService<IClusterStateStore>();
            var pluginRegistry = (IPluginRegistry?)sp.GetService<PluginLifecycleManager>() ?? sp.GetService<IPluginRegistry>();
            Func<CheckPluginRequest, CancellationToken, ValueTask<CheckPluginResponse>>? pluginChecker =
                pluginRegistry is null
                    ? null
                    : (req, ct) => CheckPluginAgainstRegistryAsync(pluginRegistry, clusterStore, req, ct);

            return new ClusterNodeRpcHandler(
                clusterStore,
                sp.GetRequiredService<IFrontierStore>(),
                sp.GetService<IShardRouter>(),
                pluginChecker: pluginChecker,
                timeProvider: sp.GetService<TimeProvider>(),
                controlPlaneStore: sp.GetService<IControlPlaneStore>());
        });

        services.TryAddSingleton(sp => new ControlPlaneCoordinator(
            sp.GetRequiredService<IFrontierStore>(),
            sp.GetRequiredService<IControlPlaneStore>(),
            sp.GetRequiredService<IQuotaGrantAuthority>(),
            sp.GetRequiredService<ISchedulePlanStore>(),
            sp.GetRequiredService<ITriggerEngine>(),
            sp.GetRequiredService<SpiderRegistrationRegistry>(),
            sp.GetRequiredService<IRequestExecutor>(),
            sp.GetRequiredService<ISessionStore>(),
            sp.GetRequiredService<ExecutionObserverDispatcher>(),
            sp.GetRequiredService<PipelineProcessor>(),
            sp.GetRequiredService<ControlPlaneEventHub>(),
            sp.GetRequiredService<ControlPlaneOptions>(),
            sp.GetService<PluginLifecycleManager>(),
            sp.GetService<DevelopmentSessionManager>(),
            sp.GetService<TimeProvider>()));

        services.AddOpenApi("v1");
        services.AddGrpc(o => o.Interceptors.Add<ControlPlaneGrpcMetricsInterceptor>());

        if (startBackgroundServices)
        {
            services.AddHostedService<HostTaskWorkerService>();
            services.AddHostedService<HostTriggerSchedulerService>();
            services.AddHostedService<HostMaintenanceAndWebhookService>();
        }

        return services;
    }

    private static async ValueTask<CheckPluginResponse> CheckPluginAgainstRegistryAsync(
        IPluginRegistry pluginRegistry,
        IClusterStateStore clusterStore,
        CheckPluginRequest request,
        CancellationToken ct)
    {
        if (string.IsNullOrWhiteSpace(request.PackageId) ||
            string.IsNullOrWhiteSpace(request.Version) ||
            string.IsNullOrWhiteSpace(request.ContentHash))
        {
            return new CheckPluginResponse
            {
                Compatible = false,
                Verified = false,
                Reason = "package_id, version, and content_hash are required.",
            };
        }

        PackageVersionKey targetKey;
        try
        {
            targetKey = new PackageVersionKey(request.PackageId, request.Version, request.ContentHash);
        }
        catch (ArgumentException ex)
        {
            return new CheckPluginResponse
            {
                Compatible = false,
                Verified = false,
                Reason = ex.Message,
            };
        }

        var record = await pluginRegistry.GetVersionAsync(targetKey, ct).ConfigureAwait(false);
        if (record is not null)
        {
            var usable = record.State is PluginVersionState.Active or PluginVersionState.Loaded or PluginVersionState.Validated or PluginVersionState.Draining;
            if (usable && request.RequiredCapabilities.Count > 0)
            {
                var poolWorkers = await clusterStore.ListWorkerNodesAsync(ct).ConfigureAwait(false);
                var capSatisfied = false;
                foreach (var w in poolWorkers)
                {
                    if (w.Registration.State != WorkerState.Active)
                    {
                        continue;
                    }

                    var matchesAll = true;
                    foreach (var cap in request.RequiredCapabilities)
                    {
                        if (!w.Registration.Capabilities.Contains(cap, StringComparer.OrdinalIgnoreCase))
                        {
                            matchesAll = false;
                            break;
                        }
                    }

                    if (matchesAll)
                    {
                        capSatisfied = true;
                        break;
                    }
                }

                if (!capSatisfied)
                {
                    return new CheckPluginResponse
                    {
                        Compatible = false,
                        Verified = true,
                        ActiveVersion = record.VersionKey.Version,
                        ActiveContentHash = record.VersionKey.ContentHash,
                        Reason = "missing_required_capabilities",
                    };
                }
            }

            return new CheckPluginResponse
            {
                Compatible = usable,
                Verified = usable,
                ActiveVersion = record.VersionKey.Version,
                ActiveContentHash = record.VersionKey.ContentHash,
                Reason = usable
                    ? $"verified_by_plugin_registry:{record.State}"
                    : $"plugin_version_not_usable:{record.State}",
            };
        }

        // If IPluginRegistry has versions for this packageId, surface the active version and reject hash/version mismatch.
        var knownVersions = await pluginRegistry.ListVersionsAsync(request.PackageId, ct).ConfigureAwait(false);
        if (knownVersions.Count > 0)
        {
            var active = knownVersions.FirstOrDefault(static v => v.State == PluginVersionState.Active) ?? knownVersions[0];
            return new CheckPluginResponse
            {
                Compatible = false,
                Verified = false,
                ActiveVersion = active.VersionKey.Version,
                ActiveContentHash = active.VersionKey.ContentHash,
                Reason = $"Requested plugin '{targetKey}' did not match verified package in PluginLifecycleManager.",
            };
        }

        // Fallback to active remote worker pool when packages are managed exclusively on remote workers.
        var workers = await clusterStore.ListWorkerNodesAsync(ct).ConfigureAwait(false);
        foreach (var w in workers)
        {
            if (w.Registration.State != WorkerState.Active || !w.Registration.PluginVersions.Contains(targetKey))
            {
                continue;
            }

            var hasAllCaps = true;
            foreach (var cap in request.RequiredCapabilities)
            {
                if (!w.Registration.Capabilities.Contains(cap, StringComparer.OrdinalIgnoreCase))
                {
                    hasAllCaps = false;
                    break;
                }
            }

            if (hasAllCaps)
            {
                return new CheckPluginResponse
                {
                    Compatible = true,
                    Verified = true,
                    ActiveVersion = targetKey.Version,
                    ActiveContentHash = targetKey.ContentHash,
                    Reason = "verified_on_active_worker_pool",
                };
            }
        }

        return new CheckPluginResponse
        {
            Compatible = false,
            Verified = false,
            Reason = $"Plugin '{targetKey}' was not found in PluginLifecycleManager or active worker pool.",
        };
    }
}
