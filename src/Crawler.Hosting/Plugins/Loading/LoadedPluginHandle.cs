using System.Diagnostics.CodeAnalysis;
using System.Runtime.CompilerServices;
using Crawler.Abstractions.Identifiers;
using Crawler.Abstractions.Ports;
using Crawler.Sdk.Registration;

namespace Crawler.Hosting.Plugins.Loading;

/// <summary>
/// Scoped execution lease guarding an active loaded Spider Package version against unloading while
/// an operation or handler is executing. Always dispose promptly in a <c>using</c> block so no
/// strong references outlive the execution attempt (Design 06 §2).
/// </summary>
public sealed class PluginExecutionLease : IDisposable
{
    private LoadedPluginHandle? _handle;
    private SpiderRegistrationRegistry? _registry;

    internal PluginExecutionLease(LoadedPluginHandle handle, SpiderRegistrationRegistry registry)
    {
        _handle = handle;
        _registry = registry;
        VersionKey = handle.VersionKey;
        Manifest = handle.Manifest;
        Definitions = handle.Definitions;
    }

    /// <summary>Gets the immutable version key pinned for this execution lease.</summary>
    public PackageVersionKey VersionKey { get; }

    /// <summary>Gets the validated package manifest.</summary>
    public SpiderPackageManifest Manifest { get; }

    /// <summary>Gets the immutable host-side Spider metadata definitions.</summary>
    public IReadOnlyList<SpiderDefinition> Definitions { get; }

    /// <summary>
    /// Gets the active zero-reflection <see cref="SpiderRegistrationRegistry"/> for the duration of this lease.
    /// </summary>
    public SpiderRegistrationRegistry Registry =>
        _registry ?? throw new ObjectDisposedException(nameof(PluginExecutionLease));

    /// <summary>
    /// Releases the execution lease and clears strong references to the plugin registry.
    /// </summary>
    public void Dispose()
    {
        var handle = Interlocked.Exchange(ref _handle, null);
        _registry = null;
        handle?.ReleaseExecutionLease();
    }
}

/// <summary>
/// Tracks a loaded Spider Package version, its collectible <see cref="PluginLoadContext"/>, its
/// <see cref="SpiderRegistrationRegistry"/>, and its active execution lease count (Design 06 §1–§2).
/// All strong references to plugin types and contexts are atomically cleared upon unload.
/// </summary>
public sealed class LoadedPluginHandle
{
    private readonly Lock _gate = new();
    private readonly WeakReference _finalizationWeakRef;
    private PluginLoadContext? _context;
    private SpiderRegistrationRegistry? _registry;
    private int _activeExecutionLeases;
    private bool _detached;

    internal LoadedPluginHandle(
        PackageVersionKey versionKey,
        SpiderPackageManifest manifest,
        string artifactDirectory,
        IReadOnlyList<SpiderDefinition> definitions,
        PluginLoadContext context,
        SpiderRegistrationRegistry registry)
    {
        VersionKey = versionKey;
        Manifest = manifest;
        ArtifactDirectory = artifactDirectory;
        Definitions = definitions;
        WeakContextReference = new WeakReference<PluginLoadContext>(context);
        _finalizationWeakRef = new WeakReference(context, trackResurrection: true);
        _context = context;
        _registry = registry;
    }

    /// <summary>Gets the authoritative package version key.</summary>
    public PackageVersionKey VersionKey { get; }

    /// <summary>Gets the validated package manifest.</summary>
    public SpiderPackageManifest Manifest { get; }

    /// <summary>Gets the immutable on-disk artifact directory path.</summary>
    public string ArtifactDirectory { get; }

    /// <summary>Gets the immutable host-only Spider definitions (no plugin type references).</summary>
    public IReadOnlyList<SpiderDefinition> Definitions { get; }

    /// <summary>Gets a typed weak reference to the underlying collectible <see cref="PluginLoadContext"/>.</summary>
    public WeakReference<PluginLoadContext> WeakContextReference { get; }

    /// <summary>Gets the current number of active in-flight execution leases referencing this loaded version.</summary>
    public int ActiveExecutionLeases
    {
        get
        {
            lock (_gate)
            {
                return _activeExecutionLeases;
            }
        }
    }

    /// <summary>Gets a value indicating whether unload/detachment has already been initiated.</summary>
    public bool IsDetached
    {
        get
        {
            lock (_gate)
            {
                return _detached;
            }
        }
    }

    /// <summary>
    /// Attempts to acquire a reference-counted execution lease against this loaded plugin version.
    /// Returns <see langword="false"/> if the plugin has already begun unloading.
    /// </summary>
    public bool TryAcquireExecutionLease([NotNullWhen(true)] out PluginExecutionLease? lease)
    {
        lock (_gate)
        {
            if (_detached || _registry is null || _context is null)
            {
                lease = null;
                return false;
            }

            _activeExecutionLeases++;
            lease = new PluginExecutionLease(this, _registry);
            return true;
        }
    }

    internal void ReleaseExecutionLease()
    {
        lock (_gate)
        {
            if (_activeExecutionLeases > 0)
            {
                _activeExecutionLeases--;
            }
        }
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    internal bool TryDetachAndInitiateUnload(out WeakReference? finalizationWeakRef, out int activeLeases)
    {
        PluginLoadContext? contextToUnload;
        lock (_gate)
        {
            activeLeases = _activeExecutionLeases;
            if (_activeExecutionLeases > 0)
            {
                finalizationWeakRef = null;
                return false;
            }

            if (_detached)
            {
                finalizationWeakRef = _finalizationWeakRef;
                return true;
            }

            _detached = true;
            contextToUnload = _context;
            _context = null;
            _registry = null;
        }

        if (contextToUnload is not null)
        {
            contextToUnload.Unload();
            StjCollectibleCacheEvictor.EvictUnloadedContextEntries(contextToUnload);
        }

        finalizationWeakRef = _finalizationWeakRef;
        return true;
    }
}
