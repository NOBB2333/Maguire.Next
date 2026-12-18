using Crawler.Abstractions.Ports;
using Crawler.Abstractions.Resources;
using Crawler.Scheduling.Fairness;
using Crawler.Scheduling.Resources;
using Crawler.Scheduling.Timing;
using Crawler.Scheduling.Triggers;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;

namespace Crawler.Hosting.Composition;

/// <summary>
/// Composition-root options assembling Crawler V7's scheduling, distributed resource governance,
/// DRR fairness, hierarchical timing wheel, and Cronos Trigger Engine (TECHNICAL-SPEC.md §8.2–§8.4, Design 08).
/// </summary>
public sealed class CrawlerSchedulingOptions
{
    /// <summary>Gets or sets the <see cref="ClusterResourceGovernor"/> options.</summary>
    public ClusterResourceGovernorOptions Governor { get; set; } = new();

    /// <summary>Gets or sets the <see cref="AutoThrottleController"/> options (disabled by default unless configured).</summary>
    public AutoThrottleOptions AutoThrottle { get; set; } = new() { Enabled = false };

    /// <summary>Gets or sets the <see cref="DrrFairScheduler"/> options.</summary>
    public DrrFairSchedulerOptions FairScheduler { get; set; } = new();

    /// <summary>Gets or sets the <see cref="HierarchicalTimingWheel"/> options.</summary>
    public HierarchicalTimingWheelOptions TimingWheel { get; set; } = new();

    /// <summary>Gets or sets the <see cref="CronosTriggerEngine"/> options.</summary>
    public CronosTriggerEngineOptions TriggerEngine { get; set; } = new();

    /// <summary>Gets or sets optional initial policies applied when using the default in-memory quota authority.</summary>
    public IReadOnlyList<ResourcePolicy>? InitialResourcePolicies { get; set; }

    /// <summary>Gets or sets an optional explicit <see cref="IQuotaGrantAuthority"/> (e.g., PostgreSQL or SQLite authority).</summary>
    public IQuotaGrantAuthority? QuotaGrantAuthority { get; set; }

    /// <summary>Gets or sets an optional explicit <see cref="ISchedulePlanStore"/> (e.g., PostgreSQL or SQLite plan store).</summary>
    public ISchedulePlanStore? SchedulePlanStore { get; set; }

    /// <summary>Gets or sets an optional shared <see cref="TimeProvider"/> for deterministic scheduling tests.</summary>
    public TimeProvider? TimeProvider { get; set; }

    /// <summary>Validates all nested scheduling option groups.</summary>
    public void Validate()
    {
        Governor.Validate();
        AutoThrottle.Validate();
        FairScheduler.Validate();
        TimingWheel.Validate();
        TriggerEngine.Validate();
    }
}

/// <summary>
/// Dependency injection composition extensions registering Crawler V7's scheduling, quota governance,
/// DRR fairness, hierarchical timing wheel, and Cronos trigger engine at the composition root.
/// </summary>
public static class CrawlerSchedulingServiceCollectionExtensions
{
    /// <summary>
    /// Registers <see cref="ClusterResourceGovernor"/>, <see cref="AutoThrottleController"/>,
    /// <see cref="DrrFairScheduler"/>, <see cref="HierarchicalTimingWheel"/>, and <see cref="CronosTriggerEngine"/>
    /// against either a pre-registered/configured authoritative store (PostgreSQL/SQLite) or embedded in-memory defaults.
    /// </summary>
    public static IServiceCollection AddCrawlerScheduling(
        this IServiceCollection services,
        Action<CrawlerSchedulingOptions>? configure = null)
    {
        ArgumentNullException.ThrowIfNull(services);

        var options = new CrawlerSchedulingOptions();
        configure?.Invoke(options);
        options.Validate();

        services.Replace(ServiceDescriptor.Singleton(options.Governor));
        services.Replace(ServiceDescriptor.Singleton(options.AutoThrottle));
        services.Replace(ServiceDescriptor.Singleton(options.FairScheduler));
        services.Replace(ServiceDescriptor.Singleton(options.TimingWheel));
        services.Replace(ServiceDescriptor.Singleton(options.TriggerEngine));

        if (options.QuotaGrantAuthority is not null)
        {
            services.Replace(ServiceDescriptor.Singleton(options.QuotaGrantAuthority));
        }
        else
        {
            services.TryAddSingleton<IQuotaGrantAuthority>(sp =>
                new InMemoryQuotaGrantAuthority(
                    options.InitialResourcePolicies,
                    options.TimeProvider ?? sp.GetService<TimeProvider>()));
        }

        if (options.SchedulePlanStore is not null)
        {
            services.Replace(ServiceDescriptor.Singleton(options.SchedulePlanStore));
        }
        else
        {
            services.TryAddSingleton<ISchedulePlanStore>(sp =>
                new InMemorySchedulePlanStore(options.TimeProvider ?? sp.GetService<TimeProvider>()));
        }

        services.TryAddSingleton(sp => new AutoThrottleController(
            sp.GetRequiredService<AutoThrottleOptions>(),
            options.TimeProvider ?? sp.GetService<TimeProvider>()));

        services.Replace(ServiceDescriptor.Singleton(sp => new ClusterResourceGovernor(
            sp.GetRequiredService<IQuotaGrantAuthority>(),
            sp.GetRequiredService<ClusterResourceGovernorOptions>(),
            sp.GetRequiredService<AutoThrottleController>(),
            options.TimeProvider ?? sp.GetService<TimeProvider>())));
        services.Replace(ServiceDescriptor.Singleton<IResourceGovernor>(sp =>
            sp.GetRequiredService<ClusterResourceGovernor>()));

        services.TryAddSingleton(sp => new DrrFairScheduler(
            sp.GetRequiredService<DrrFairSchedulerOptions>(),
            options.TimeProvider ?? sp.GetService<TimeProvider>()));
        services.TryAddSingleton<IScheduler>(sp => sp.GetRequiredService<DrrFairScheduler>());

        services.TryAddSingleton(sp => new HierarchicalTimingWheel(
            options.TimeProvider ?? sp.GetService<TimeProvider>(),
            sp.GetRequiredService<HierarchicalTimingWheelOptions>()));
        services.TryAddSingleton<IDelayQueue>(sp => sp.GetRequiredService<HierarchicalTimingWheel>());

        services.TryAddSingleton(sp => new CronosTriggerEngine(
            sp.GetRequiredService<ISchedulePlanStore>(),
            sp.GetRequiredService<CronosTriggerEngineOptions>(),
            options.TimeProvider ?? sp.GetService<TimeProvider>()));
        services.TryAddSingleton<ITriggerEngine>(sp => sp.GetRequiredService<CronosTriggerEngine>());

        return services;
    }
}
