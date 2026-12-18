using Crawler.Abstractions.Execution;
using Crawler.Abstractions.Identifiers;
using Crawler.Abstractions.Ports;
using Crawler.Abstractions.StateMachines;
using Crawler.Hosting.Composition;
using Crawler.Hosting.Plugins.Lifecycle;
using Crawler.Hosting.Plugins.Loading;
using Crawler.Sdk.Registration;

namespace Crawler.Hosting.ControlPlane;

/// <summary>
/// Unified <see cref="ISpiderTaskDispatcher"/> resolving pinned Spider versions seamlessly across both:
/// (1) dynamically loaded formal Spider Packages managed by <see cref="PluginLifecycleManager"/> (using short-lived
/// <see cref="PluginExecutionLease"/> scopes so collectible ALCs can always unload cleanly), and
/// (2) compiled in-process Spiders registered in <see cref="SpiderRegistrationRegistry"/>.
/// Strictly enforces pinned <see cref="TaskDispatchContext.SpiderVersionHash"/> and NEVER dispatches development sessions.
/// </summary>
public sealed class HybridSpiderTaskDispatcher : ISpiderTaskDispatcher
{
    private readonly SpiderRegistrationRegistry _inProcessRegistry;
    private readonly ISessionStore _sessionStore;
    private readonly PluginLifecycleManager? _pluginLifecycle;
    private readonly IServiceProvider? _serviceProvider;
    private readonly SdkSpiderDispatcher _inProcessDispatcher;

    /// <summary>Initializes a <see cref="HybridSpiderTaskDispatcher"/>.</summary>
    public HybridSpiderTaskDispatcher(
        SpiderRegistrationRegistry inProcessRegistry,
        ISessionStore sessionStore,
        PluginLifecycleManager? pluginLifecycle = null,
        IServiceProvider? serviceProvider = null)
    {
        ArgumentNullException.ThrowIfNull(inProcessRegistry);
        ArgumentNullException.ThrowIfNull(sessionStore);

        _inProcessRegistry = inProcessRegistry;
        _sessionStore = sessionStore;
        _pluginLifecycle = pluginLifecycle;
        _serviceProvider = serviceProvider;
        _inProcessDispatcher = new SdkSpiderDispatcher(inProcessRegistry, sessionStore, serviceProvider);
    }

    /// <inheritdoc />
    public async ValueTask<TaskExecutionOutcome> DispatchOperationAsync(
        TaskDispatchContext context,
        IRequestExecutor requestExecutor,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(context);
        ArgumentNullException.ThrowIfNull(requestExecutor);

        var pluginLease = await TryAcquirePluginLeaseAsync(context.RunId, context.SpiderId, context.SpiderVersionHash, ct)
            .ConfigureAwait(false);
        if (pluginLease is not null)
        {
            using (pluginLease)
            {
                var dispatcher = new SdkSpiderDispatcher(pluginLease.Registry, _sessionStore, _serviceProvider);
                return await dispatcher.DispatchOperationAsync(context, requestExecutor, ct).ConfigureAwait(false);
            }
        }

        return await _inProcessDispatcher.DispatchOperationAsync(context, requestExecutor, ct).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async ValueTask<TaskExecutionOutcome> DispatchHandlerAsync(
        TaskDispatchContext context,
        CrawlResponse response,
        IRequestExecutor requestExecutor,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(context);
        ArgumentNullException.ThrowIfNull(response);
        ArgumentNullException.ThrowIfNull(requestExecutor);

        var pluginLease = await TryAcquirePluginLeaseAsync(context.RunId, context.SpiderId, context.SpiderVersionHash, ct)
            .ConfigureAwait(false);
        if (pluginLease is not null)
        {
            using (pluginLease)
            {
                var dispatcher = new SdkSpiderDispatcher(pluginLease.Registry, _sessionStore, _serviceProvider);
                return await dispatcher.DispatchHandlerAsync(context, response, requestExecutor, ct).ConfigureAwait(false);
            }
        }

        return await _inProcessDispatcher.DispatchHandlerAsync(context, response, requestExecutor, ct).ConfigureAwait(false);
    }

    private async ValueTask<PluginExecutionLease?> TryAcquirePluginLeaseAsync(
        RunId runId,
        SpiderId spiderId,
        string versionHash,
        CancellationToken ct)
    {
        if (_pluginLifecycle is null)
        {
            return null;
        }

        // 1. Check explicit pinned run lease first (O(1) fast path).
        var lease = await _pluginLifecycle.TryAcquireRunExecutionLeaseAsync(runId, ct).ConfigureAwait(false);
        if (lease is not null)
        {
            return lease;
        }

        // 2. Match exact pinned ContentHash across formal loaded/active/draining plugin versions (e.g. cold boot or multi-node).
        var versions = await _pluginLifecycle.ListVersionsAsync(ct: ct).ConfigureAwait(false);
        foreach (var record in versions)
        {
            if (record.State is not (PluginVersionState.Active or PluginVersionState.Draining or PluginVersionState.Loaded))
            {
                continue;
            }

            if (!string.IsNullOrWhiteSpace(versionHash) &&
                !string.Equals(record.VersionKey.ContentHash, versionHash, StringComparison.OrdinalIgnoreCase))
            {
                continue;
            }

            if (!record.Manifest.Spiders.Any(s => s.Id == spiderId))
            {
                continue;
            }

            if (_pluginLifecycle.Loader.TryAcquireExecutionLease(record.VersionKey, out var directLease))
            {
                return directLease;
            }

            // Cold-boot / cross-process reload: load the exact validated version into this worker's ALC.
            var loaded = await _pluginLifecycle.LoadVersionAsync(record.VersionKey, ct).ConfigureAwait(false);
            if (loaded.Succeeded && _pluginLifecycle.Loader.TryAcquireExecutionLease(record.VersionKey, out var reloadedLease))
            {
                return reloadedLease;
            }
        }

        return null;
    }
}
