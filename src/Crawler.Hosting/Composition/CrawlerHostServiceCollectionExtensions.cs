using Crawler.Abstractions.Observability;
using Crawler.Abstractions.Ports;
using Crawler.Abstractions.Resources;
using Crawler.Hosting.Logging;
using Crawler.Hosting.Plugins.Development;
using Crawler.Hosting.Plugins.Discovery;
using Crawler.Hosting.Plugins.Lifecycle;
using Crawler.Hosting.Plugins.Loading;
using Crawler.Hosting.Plugins.Packaging;
using Crawler.Hosting.Plugins.Registry;
using Crawler.Runtime.Execution;
using Crawler.Runtime.Observability;
using Crawler.Sdk.Registration;
using Crawler.Transport.Http;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Serilog.Core;

namespace Crawler.Hosting.Composition;

/// <summary>
/// Unified composition-root options assembling Crawler V7's vertical slice
/// (SDK registry, Runtime engine, FixedRequestExecutor, PipelineProcessor, StandardHttpTransport,
/// LocalBaselineResourceGovernor, bounded Serilog, and OpenTelemetry).
/// </summary>
public sealed class CrawlerVerticalSliceOptions
{
    /// <summary>Gets or sets the bounded Serilog logging options.</summary>
    public CrawlerLoggingOptions Logging { get; set; } = new();

    /// <summary>Gets or sets the 3-boundary runtime observability options.</summary>
    public RuntimeObservabilityOptions Observability { get; set; } = new();

    /// <summary>Gets or sets the standard HTTP transport options.</summary>
    public HttpTransportOptions HttpTransport { get; set; } = new();

    /// <summary>Gets or sets the fixed request executor options.</summary>
    public FixedRequestExecutorOptions RequestExecutor { get; set; } = new();

    /// <summary>Gets or sets the bounded pipeline processor options.</summary>
    public PipelineOptions Pipeline { get; set; } = new();

    /// <summary>Gets or sets optional initial resource policies applied to the baseline resource governor.</summary>
    public IReadOnlyList<ResourcePolicy>? InitialResourcePolicies { get; set; }

    /// <summary>Gets or sets an optional additional inner Serilog sink wired behind <see cref="BoundedSerilogSink"/>.</summary>
    public ILogEventSink? AdditionalLogSink { get; set; }

    /// <summary>Gets or sets an optional passive <see cref="IExecutionObserver"/> wired once at composition time.</summary>
    public IExecutionObserver? ExecutionObserver { get; set; }

    /// <summary>Gets or sets an optional shared <see cref="TimeProvider"/> for deterministic testing.</summary>
    public TimeProvider? TimeProvider { get; set; }

    /// <summary>Gets or sets an optional callback populating the <see cref="SpiderRegistrationRegistry"/>.</summary>
    public Action<SpiderRegistrationRegistry>? ConfigureSpiders { get; set; }
}

/// <summary>
/// Composition root dependency injection extensions assembling Crawler V7 engines without hot-path service location
/// (TECHNICAL-SPEC.md §2.2, Design 04 §2, Design 11 §1).
/// </summary>
public static class CrawlerHostServiceCollectionExtensions
{
    /// <summary>
    /// Registers the complete Crawler V7 vertical slice (bounded Serilog + OTel + SDK registry + Runtime engine + HTTP transport).
    /// </summary>
    public static IServiceCollection AddCrawlerVerticalSlice(
        this IServiceCollection services,
        Action<CrawlerVerticalSliceOptions>? configure = null)
    {
        ArgumentNullException.ThrowIfNull(services);

        var options = new CrawlerVerticalSliceOptions();
        configure?.Invoke(options);

        options.Logging.Validate();
        options.Observability.Validate();
        options.HttpTransport.Validate();
        options.RequestExecutor.Validate();
        options.Pipeline.Validate();

        services.AddCrawlerLoggingAndTelemetry(
            options.Logging,
            options.Observability,
            options.AdditionalLogSink,
            options.ExecutionObserver,
            options.TimeProvider);

        var registry = new SpiderRegistrationRegistry();
        options.ConfigureSpiders?.Invoke(registry);
        services.TryAddSingleton(registry);
        services.TryAddSingleton<ISpiderCatalog>(sp => sp.GetRequiredService<SpiderRegistrationRegistry>());

        services.TryAddSingleton<IResourceGovernor>(_ =>
            new LocalBaselineResourceGovernor(options.InitialResourcePolicies, options.TimeProvider));
        services.TryAddSingleton<ISessionStore>(_ => new InMemorySessionStore(options.TimeProvider));

        services.AddSingleton(options.HttpTransport);
        services.AddSingleton<StandardHttpTransport>(sp =>
            new StandardHttpTransport(sp.GetRequiredService<HttpTransportOptions>()));
        services.AddSingleton<ITransport>(sp => sp.GetRequiredService<StandardHttpTransport>());

        services.AddSingleton(options.RequestExecutor);
        services.TryAddSingleton<IRequestExecutor>(sp => new FixedRequestExecutor(
            sp.GetServices<ITransport>(),
            sp.GetRequiredService<IResourceGovernor>(),
            sp.GetRequiredService<ISessionStore>(),
            sp.GetRequiredService<ExecutionObserverDispatcher>(),
            sp.GetRequiredService<FixedRequestExecutorOptions>()));

        services.TryAddSingleton<ISpiderTaskDispatcher>(sp => new SdkSpiderDispatcher(
            sp.GetRequiredService<SpiderRegistrationRegistry>(),
            sp.GetRequiredService<ISessionStore>(),
            sp));

        services.AddSingleton(options.Pipeline);
        services.TryAddSingleton(sp => new PipelineProcessor(
            sp.GetRequiredService<PipelineOptions>(),
            sp.GetService<IResultSink>(),
            sp.GetService<IChildTaskSink>(),
            sp.GetService<IAssetEffectsSink>(),
            sp.GetService<IEventPublisher>(),
            sp.GetService<ICheckpointSink>()));

        services.TryAddSingleton(sp => new TaskExecutionEngine(
            sp.GetRequiredService<ISpiderTaskDispatcher>(),
            sp.GetRequiredService<IRequestExecutor>(),
            sp.GetRequiredService<PipelineProcessor>(),
            sp.GetRequiredService<ExecutionObserverDispatcher>(),
            options.TimeProvider));

        return services;
    }

    /// <summary>
    /// Registers the Spider Package packaging, atomic staging installer, collectible ALC plugin loader,
    /// formal plugin lifecycle registry, drop-directory reconciler, and isolated development session manager (Design 05–07).
    /// </summary>
    public static IServiceCollection AddCrawlerPluginRuntime(
        this IServiceCollection services,
        Action<PluginPackagingOptions>? configurePackaging = null,
        Action<PackageReconciliationOptions>? configureReconciliation = null,
        Action<DevelopmentSessionOptions>? configureDevelopment = null,
        TimeProvider? timeProvider = null)
    {
        ArgumentNullException.ThrowIfNull(services);

        var packagingOptions = new PluginPackagingOptions();
        configurePackaging?.Invoke(packagingOptions);
        packagingOptions.Validate();

        var reconciliationOptions = new PackageReconciliationOptions();
        configureReconciliation?.Invoke(reconciliationOptions);

        var devOptions = new DevelopmentSessionOptions();
        configureDevelopment?.Invoke(devOptions);
        devOptions.Validate();

        services.TryAddSingleton(packagingOptions);
        services.TryAddSingleton(reconciliationOptions);
        services.TryAddSingleton(devOptions);

        services.TryAddSingleton(sp => new SpiderPackagePacker(sp.GetRequiredService<PluginPackagingOptions>()));
        services.TryAddSingleton(sp => new SpiderPackageStagingInstaller(sp.GetRequiredService<PluginPackagingOptions>()));
        services.TryAddSingleton(sp => new CollectibleAlcPluginLoader(
            sp.GetRequiredService<PluginPackagingOptions>(),
            timeProvider ?? sp.GetService<TimeProvider>()));
        services.TryAddSingleton<IPluginLoader>(sp => sp.GetRequiredService<CollectibleAlcPluginLoader>());

        services.TryAddSingleton(sp => new FileBackedPluginStateStore(
            sp.GetRequiredService<PluginPackagingOptions>().RegistryStateFilePath,
            sp.GetRequiredService<PluginPackagingOptions>().CurrentSdkVersion));
        services.TryAddSingleton(sp => new PluginLifecycleManager(
            sp.GetRequiredService<CollectibleAlcPluginLoader>(),
            sp.GetRequiredService<SpiderPackageStagingInstaller>(),
            sp.GetRequiredService<FileBackedPluginStateStore>(),
            timeProvider ?? sp.GetService<TimeProvider>()));
        services.TryAddSingleton<IPluginRegistry>(sp => sp.GetRequiredService<PluginLifecycleManager>());

        services.TryAddSingleton(sp => new PackageDirectoryReconciler(
            sp.GetRequiredService<PluginLifecycleManager>(),
            sp.GetRequiredService<PackageReconciliationOptions>()));

        services.TryAddSingleton(sp => new DevelopmentSessionManager(
            sp.GetRequiredService<SpiderPackageStagingInstaller>(),
            sp.GetRequiredService<DevelopmentSessionOptions>(),
            timeProvider ?? sp.GetService<TimeProvider>()));

        return services;
    }
}
