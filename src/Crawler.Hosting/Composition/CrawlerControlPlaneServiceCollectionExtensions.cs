using Crawler.Abstractions.ControlPlane;
using Crawler.Abstractions.Ports;
using Crawler.Abstractions.Resources;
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
}
