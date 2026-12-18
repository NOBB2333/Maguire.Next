using System.Collections.Concurrent;
using System.Diagnostics.CodeAnalysis;
using System.Reflection;
using System.Runtime.CompilerServices;
using Crawler.Abstractions.Identifiers;
using Crawler.Abstractions.Ports;
using Crawler.Abstractions.StateMachines;
using Crawler.Hosting.Plugins.Packaging;
using Crawler.Runtime.Observability;
using Crawler.Sdk.Registration;

namespace Crawler.Hosting.Plugins.Loading;

/// <summary>
/// Native collectible <see cref="System.Runtime.Loader.AssemblyLoadContext"/> implementation of <see cref="IPluginLoader"/> (Design 06 §1).
/// Serializes per-version load/unload transitions, validates manifests against compiled registrations,
/// isolates private dependencies per package version, tracks execution leases, performs surgical STJ cache eviction
/// for unloaded collectible contexts only, and executes honest cooperative GC unload verification without faking reclamation.
/// </summary>
public sealed class CollectibleAlcPluginLoader : IPluginLoader
{
    private readonly PluginPackagingOptions _options;
    private readonly TimeProvider _timeProvider;
    private readonly ConcurrentDictionary<PackageVersionKey, LoadedPluginHandle> _activeHandles = new();
    private readonly ConcurrentDictionary<PackageVersionKey, WeakReference> _pendingUnloadVerification = new();
    private readonly KeyedAsyncLock<PackageVersionKey> _versionLocks = new();

    /// <summary>
    /// Initializes a <see cref="CollectibleAlcPluginLoader"/>.
    /// </summary>
    public CollectibleAlcPluginLoader(
        PluginPackagingOptions? options = null,
        TimeProvider? timeProvider = null)
    {
        _options = options ?? new PluginPackagingOptions();
        _options.Validate();
        _timeProvider = timeProvider ?? TimeProvider.System;
    }

    /// <summary>
    /// Gets the count of currently loaded (not yet unloaded) plugin handles tracked by this loader.
    /// </summary>
    public int LoadedCount => _activeHandles.Count;

    /// <inheritdoc />
    public async ValueTask<PluginVersionRecord> ValidateAsync(string artifactPath, CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(artifactPath);

        var now = _timeProvider.GetUtcNow();
        var fullPath = Path.GetFullPath(artifactPath);
        if (!Directory.Exists(fullPath))
        {
            return CreateValidationFailedRecord(fullPath, now, $"Artifact directory '{fullPath}' does not exist.");
        }

        var manifestPath = Path.Combine(fullPath, SpiderManifestValidator.ManifestFileName);
        var manifestResult = SpiderManifestValidator.ParseAndValidateFile(manifestPath, _options.CurrentSdkVersion);
        if (!manifestResult.IsValid || manifestResult.Manifest is null)
        {
            return CreateValidationFailedRecord(fullPath, now, string.Join("; ", manifestResult.Errors));
        }

        var manifest = manifestResult.Manifest;
        try
        {
            SpiderPackagePacker.ValidateRequiredPackageFiles(fullPath, manifest);
            var files = SpiderPackageHasher.CollectCanonicalFiles(fullPath);
            if (files.Count == 0)
            {
                return CreateValidationFailedRecord(fullPath, now, "Artifact directory contains no files.", manifest);
            }

            if (files.Count > _options.MaxArchiveEntries)
            {
                return CreateValidationFailedRecord(
                    fullPath,
                    now,
                    $"Package contains {files.Count} files, exceeding MaxArchiveEntries ({_options.MaxArchiveEntries}).",
                    manifest);
            }

            long totalBytes = 0;
            foreach (var (relativePath, filePath) in files)
            {
                if (SpiderManifestValidator.IsForbiddenRuntimeDumpFile(relativePath))
                {
                    return CreateValidationFailedRecord(
                        fullPath,
                        now,
                        $"Package contains forbidden host runtime binary '{relativePath}'.",
                        manifest);
                }

                var fileLen = new FileInfo(filePath).Length;
                if (fileLen > _options.MaxSingleEntryBytes)
                {
                    return CreateValidationFailedRecord(
                        fullPath,
                        now,
                        $"Package file '{relativePath}' ({fileLen} bytes) exceeds MaxSingleEntryBytes ({_options.MaxSingleEntryBytes}).",
                        manifest);
                }

                totalBytes += fileLen;
                if (totalBytes > _options.MaxUncompressedArchiveBytes)
                {
                    return CreateValidationFailedRecord(
                        fullPath,
                        now,
                        $"Package total size ({totalBytes} bytes) exceeds MaxUncompressedArchiveBytes ({_options.MaxUncompressedArchiveBytes}).",
                        manifest);
                }
            }

            var contentHash = await SpiderPackageHasher.ComputeDirectoryHashAsync(fullPath, ct).ConfigureAwait(false);
            var versionKey = new PackageVersionKey(manifest.PackageId, manifest.Version, contentHash);
            return new PluginVersionRecord(
                versionKey,
                PluginVersionState.Validated,
                manifest,
                fullPath,
                now,
                now);
        }
        catch (Exception ex) when (ex is IOException or InvalidDataException or UnauthorizedAccessException or System.Text.Json.JsonException)
        {
            return CreateValidationFailedRecord(fullPath, now, ex.Message, manifest);
        }
    }

    /// <inheritdoc />
    public ValueTask<PluginLoadResult> LoadAsync(PluginVersionRecord validatedRecord, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(validatedRecord);
        ct.ThrowIfCancellationRequested();

        return LoadAsync(validatedRecord.ArtifactPath, validatedRecord.Manifest, validatedRecord.VersionKey, ct);
    }

    /// <summary>
    /// Loads a validated Spider Package directory into an isolated collectible <see cref="PluginLoadContext"/>,
    /// invokes its compiled <see cref="ISpiderRegistration"/> entry point, and cross-validates manifest declarations
    /// against actual registered Spiders, Operations, and Handlers.
    /// </summary>
    public async ValueTask<PluginLoadResult> LoadAsync(
        string artifactDirectory,
        SpiderPackageManifest manifest,
        PackageVersionKey versionKey,
        CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(artifactDirectory);
        ArgumentNullException.ThrowIfNull(manifest);
        ArgumentNullException.ThrowIfNull(versionKey);
        ct.ThrowIfCancellationRequested();

        using var keyLease = await _versionLocks.AcquireAsync(versionKey, ct).ConfigureAwait(false);
        var now = _timeProvider.GetUtcNow();
        var fullDir = Path.GetFullPath(artifactDirectory);

        if (_activeHandles.TryGetValue(versionKey, out var existingHandle))
        {
            var existingRecord = new PluginVersionRecord(
                versionKey,
                PluginVersionState.Loaded,
                manifest,
                fullDir,
                now,
                now);
            return new PluginLoadResult(true, existingRecord, existingHandle.Definitions);
        }

        if (_pendingUnloadVerification.TryGetValue(versionKey, out var pendingWeakRef))
        {
            if (pendingWeakRef.IsAlive)
            {
                var failed = new PluginVersionRecord(
                    versionKey,
                    PluginVersionState.LoadFailed,
                    manifest,
                    fullDir,
                    now,
                    now,
                    FailureReason: $"Previous unload of '{versionKey}' is still pending GC reclamation.");
                return new PluginLoadResult(false, failed, Array.Empty<SpiderDefinition>(), failed.FailureReason);
            }

            _pendingUnloadVerification.TryRemove(KeyValuePair.Create(versionKey, pendingWeakRef));
        }

        var (succeeded, definitions, errorMessage) = LoadIntoIsolatedContextNoInline(fullDir, manifest, versionKey);
        if (!succeeded)
        {
            var failedRecord = new PluginVersionRecord(
                versionKey,
                PluginVersionState.LoadFailed,
                manifest,
                fullDir,
                now,
                now,
                FailureReason: errorMessage);
            return new PluginLoadResult(false, failedRecord, Array.Empty<SpiderDefinition>(), errorMessage);
        }

        var loadedRecord = new PluginVersionRecord(
            versionKey,
            PluginVersionState.Loaded,
            manifest,
            fullDir,
            now,
            now);
        return new PluginLoadResult(true, loadedRecord, definitions);
    }

    /// <inheritdoc />
    public async ValueTask<PluginUnloadResult> UnloadAsync(PackageVersionKey versionKey, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(versionKey);
        ct.ThrowIfCancellationRequested();

        using var keyLease = await _versionLocks.AcquireAsync(versionKey, ct).ConfigureAwait(false);
        var (status, weakRef, activeLeases) = TryDetachForUnloadNoInline(versionKey);
        if (status == DetachStatus.ActiveLeasesPreventUnload)
        {
            return new PluginUnloadResult(
                Succeeded: false,
                VersionKey: versionKey,
                ResultingState: PluginVersionState.Draining,
                ErrorMessage: $"Cannot unload '{versionKey}' while {activeLeases} execution lease(s) are still active.");
        }

        if (status == DetachStatus.NotLoaded)
        {
            return new PluginUnloadResult(
                Succeeded: true,
                VersionKey: versionKey,
                ResultingState: PluginVersionState.Unloaded);
        }

        return CompleteUnloadVerificationLocked(versionKey, weakRef!, ct);
    }

    /// <summary>
    /// Atomically detaches an idle loaded handle and registers its <see cref="WeakReference"/> in
    /// pending unload verification without performing GC loops yet, enabling <see cref="Lifecycle.PluginLifecycleManager"/>
    /// to reject active-lease races BEFORE transitioning to <see cref="PluginVersionState.Unloading"/> (OC-02).
    /// </summary>
    internal async ValueTask<(DetachOutcome Outcome, int ActiveLeases)> TryBeginUnloadDetachAsync(
        PackageVersionKey versionKey,
        CancellationToken ct)
    {
        using var keyLease = await _versionLocks.AcquireAsync(versionKey, ct).ConfigureAwait(false);
        var (status, _, activeLeases) = TryDetachForUnloadNoInline(versionKey);
        return status switch
        {
            DetachStatus.ActiveLeasesPreventUnload => (DetachOutcome.ActiveLeasesPreventUnload, activeLeases),
            DetachStatus.Detached => (DetachOutcome.DetachedPendingVerification, 0),
            _ => (DetachOutcome.AlreadyUnloaded, 0),
        };
    }

    /// <summary>
    /// Runs bounded cooperative GC verification for a version previously detached via <see cref="TryBeginUnloadDetachAsync"/>.
    /// Preserves the <see cref="WeakReference"/> in pending verification if cancelled or still alive.
    /// </summary>
    internal async ValueTask<PluginUnloadResult> CompleteUnloadVerificationAsync(
        PackageVersionKey versionKey,
        CancellationToken ct)
    {
        using var keyLease = await _versionLocks.AcquireAsync(versionKey, ct).ConfigureAwait(false);
        if (!_pendingUnloadVerification.TryGetValue(versionKey, out var weakRef))
        {
            if (_activeHandles.ContainsKey(versionKey))
            {
                return new PluginUnloadResult(
                    Succeeded: false,
                    VersionKey: versionKey,
                    ResultingState: PluginVersionState.UnloadFailed,
                    ErrorMessage: $"Plugin '{versionKey}' is still actively loaded.");
            }

            return new PluginUnloadResult(
                Succeeded: true,
                VersionKey: versionKey,
                ResultingState: PluginVersionState.Unloaded);
        }

        return CompleteUnloadVerificationLocked(versionKey, weakRef, ct);
    }

    /// <summary>
    /// Attempts to retrieve the active <see cref="LoadedPluginHandle"/> for <paramref name="versionKey"/>.
    /// </summary>
    public bool TryGetActiveHandle(PackageVersionKey versionKey, [NotNullWhen(true)] out LoadedPluginHandle? handle)
    {
        ArgumentNullException.ThrowIfNull(versionKey);
        return _activeHandles.TryGetValue(versionKey, out handle);
    }

    /// <summary>
    /// Attempts to acquire a reference-counted <see cref="PluginExecutionLease"/> for executing
    /// Spiders registered under <paramref name="versionKey"/>.
    /// </summary>
    public bool TryAcquireExecutionLease(PackageVersionKey versionKey, [NotNullWhen(true)] out PluginExecutionLease? lease)
    {
        ArgumentNullException.ThrowIfNull(versionKey);
        if (_activeHandles.TryGetValue(versionKey, out var handle))
        {
            return handle.TryAcquireExecutionLease(out lease);
        }

        lease = null;
        return false;
    }

    /// <summary>
    /// Checks whether a loaded or pending-unload context for <paramref name="versionKey"/> still has a live ALC reference.
    /// </summary>
    public bool IsUnloadStillAlive(PackageVersionKey versionKey)
    {
        ArgumentNullException.ThrowIfNull(versionKey);
        if (_activeHandles.TryGetValue(versionKey, out var handle))
        {
            return handle.WeakContextReference.TryGetTarget(out _);
        }

        return _pendingUnloadVerification.TryGetValue(versionKey, out var weakRef) && weakRef.IsAlive;
    }

    private PluginUnloadResult CompleteUnloadVerificationLocked(
        PackageVersionKey versionKey,
        WeakReference weakRef,
        CancellationToken ct)
    {
        var collected = VerifyCooperativeCollection(weakRef, _options.MaxUnloadVerificationAttempts, ct);
        if (collected)
        {
            _pendingUnloadVerification.TryRemove(KeyValuePair.Create(versionKey, weakRef));
            return new PluginUnloadResult(
                Succeeded: true,
                VersionKey: versionKey,
                ResultingState: PluginVersionState.Unloaded);
        }

        return new PluginUnloadResult(
            Succeeded: false,
            VersionKey: versionKey,
            ResultingState: PluginVersionState.UnloadFailed,
            ErrorMessage: $"Collectible AssemblyLoadContext for '{versionKey}' remained alive after {_options.MaxUnloadVerificationAttempts} cooperative GC verification cycles; strong reference leak suspected.");
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private (bool Succeeded, IReadOnlyList<SpiderDefinition> Definitions, string? ErrorMessage)
        LoadIntoIsolatedContextNoInline(
            string fullArtifactDirectory,
            SpiderPackageManifest manifest,
            PackageVersionKey versionKey)
    {
        PluginLoadContext? alc = null;
        var registeredInMap = false;
        try
        {
            if (!Directory.Exists(fullArtifactDirectory))
            {
                return (false, Array.Empty<SpiderDefinition>(), $"Artifact directory '{fullArtifactDirectory}' does not exist.");
            }

            if (!SpiderManifestValidator.TryValidateSafeRelativePath(manifest.EntryAssembly, "entryAssembly", out var normalizedEntry, out var pathError))
            {
                return (false, Array.Empty<SpiderDefinition>(), pathError);
            }

            var entryAssemblyFullPath = Path.Combine(fullArtifactDirectory, normalizedEntry.Replace('/', Path.DirectorySeparatorChar));
            if (!SpiderManifestValidator.IsPathStrictlyContainedIn(fullArtifactDirectory, entryAssemblyFullPath) ||
                !File.Exists(entryAssemblyFullPath))
            {
                return (false, Array.Empty<SpiderDefinition>(), $"Entry assembly '{manifest.EntryAssembly}' was not found inside '{fullArtifactDirectory}'.");
            }

            alc = new PluginLoadContext($"crawler-plugin:{versionKey}", entryAssemblyFullPath, fullArtifactDirectory);
            var entryAssembly = alc.LoadEntryAssembly(entryAssemblyFullPath);
            var registry = new SpiderRegistrationRegistry();

            var registrationError = InvokeEntryRegistration(entryAssembly, manifest, versionKey, registry);
            if (registrationError is not null)
            {
                return (false, Array.Empty<SpiderDefinition>(), registrationError);
            }

            var crossCheckError = CrossValidateManifestAgainstRegistry(manifest, versionKey, registry);
            if (crossCheckError is not null)
            {
                return (false, Array.Empty<SpiderDefinition>(), crossCheckError);
            }

            var definitions = registry.GetSpiders();
            var handle = new LoadedPluginHandle(
                versionKey,
                manifest,
                fullArtifactDirectory,
                definitions,
                alc,
                registry);

            if (!_activeHandles.TryAdd(versionKey, handle))
            {
                alc.Unload();
                StjCollectibleCacheEvictor.EvictUnloadedContextEntries(alc);
                alc = null;

                return _activeHandles.TryGetValue(versionKey, out var winner)
                    ? (true, winner.Definitions, null)
                    : (false, Array.Empty<SpiderDefinition>(), $"Concurrent load state changed unexpectedly for '{versionKey}'.");
            }

            registeredInMap = true;
            return (true, definitions, null);
        }
#pragma warning disable CA1031 // Plugin load isolation boundary: convert ANY plugin exception to a sanitized pure-BCL string inside NoInlining so failed plugin exceptions never escape or pin the collectible ALC (OC-08).
        catch (Exception ex) when (ex is not OutOfMemoryException and not StackOverflowException)
        {
            var sanitized = SensitiveDataRedactor.SanitizeExceptionSummary(ex, maxLength: 512);
            return (false, Array.Empty<SpiderDefinition>(), $"Failed to load plugin '{versionKey}': {sanitized}");
        }
#pragma warning restore CA1031
        finally
        {
            if (!registeredInMap && alc is not null)
            {
                alc.Unload();
                StjCollectibleCacheEvictor.EvictUnloadedContextEntries(alc);
            }
        }
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private (DetachStatus Status, WeakReference? WeakRef, int ActiveLeases) TryDetachForUnloadNoInline(
        PackageVersionKey versionKey)
    {
        if (_activeHandles.TryGetValue(versionKey, out var handle))
        {
            if (!handle.TryDetachAndInitiateUnload(out var weakRef, out var activeLeases))
            {
                return (DetachStatus.ActiveLeasesPreventUnload, null, activeLeases);
            }

            // Register weakRef atomically BEFORE removing from _activeHandles so concurrent callers never
            // observe a gap where the ALC is neither active nor pending verification (OC-02).
            _pendingUnloadVerification[versionKey] = weakRef!;
            _activeHandles.TryRemove(KeyValuePair.Create(versionKey, handle));
            return (DetachStatus.Detached, weakRef, 0);
        }

        if (_pendingUnloadVerification.TryGetValue(versionKey, out var pendingWeakRef))
        {
            return (DetachStatus.Detached, pendingWeakRef, 0);
        }

        return (DetachStatus.NotLoaded, null, 0);
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private static bool VerifyCooperativeCollection(WeakReference weakRef, int maxAttempts, CancellationToken ct)
    {
        for (var attempt = 0; attempt < maxAttempts && weakRef.IsAlive; attempt++)
        {
            ct.ThrowIfCancellationRequested();
            GC.Collect(GC.MaxGeneration, GCCollectionMode.Aggressive, blocking: true, compacting: true);
            GC.WaitForPendingFinalizers();
            if (!weakRef.IsAlive)
            {
                return true;
            }

            // Post-finalizer Gen2 collection reclaims finalized ALC wrappers so MaxUnloadVerificationAttempts == 1 works deterministically.
            GC.Collect(GC.MaxGeneration, GCCollectionMode.Aggressive, blocking: true, compacting: true);
        }

        return !weakRef.IsAlive;
    }

    private static string? InvokeEntryRegistration(
        Assembly entryAssembly,
        SpiderPackageManifest manifest,
        PackageVersionKey versionKey,
        SpiderRegistrationRegistry registry)
    {
        var attr = entryAssembly.GetCustomAttribute<SpiderRegistrationAttribute>();
        Type? resolvedEntryType;

        if (attr is not null && string.Equals(attr.RegistrationType.FullName, manifest.EntryType, StringComparison.Ordinal))
        {
            resolvedEntryType = attr.RegistrationType;
        }
        else
        {
            resolvedEntryType = entryAssembly.GetType(manifest.EntryType, throwOnError: false, ignoreCase: false);
        }

        if (resolvedEntryType is null)
        {
            return $"Manifest entryType '{manifest.EntryType}' was not found in assembly '{entryAssembly.GetName().Name}'.";
        }

        if (!typeof(ISpiderRegistration).IsAssignableFrom(resolvedEntryType) ||
            resolvedEntryType.IsAbstract ||
            resolvedEntryType.IsInterface)
        {
            return $"Manifest entryType '{manifest.EntryType}' does not implement concrete {nameof(ISpiderRegistration)}.";
        }

        if (Activator.CreateInstance(resolvedEntryType) is not ISpiderRegistration registration)
        {
            return $"Failed to instantiate ISpiderRegistration '{manifest.EntryType}'.";
        }

        registration.Register(registry, versionKey);
        return null;
    }

    private static string? CrossValidateManifestAgainstRegistry(
        SpiderPackageManifest manifest,
        PackageVersionKey expectedVersionKey,
        SpiderRegistrationRegistry registry)
    {
        var registeredSpiders = registry.GetSpiders();
        if (registeredSpiders.Count == 0)
        {
            return $"Package '{expectedVersionKey}' registered zero Spiders.";
        }

        var manifestBySpiderId = new Dictionary<SpiderId, SpiderManifestEntry>(manifest.Spiders.Count);
        foreach (var entry in manifest.Spiders)
        {
            manifestBySpiderId[entry.Id] = entry;
        }

        var registeredBySpiderId = new Dictionary<SpiderId, SpiderDefinition>(registeredSpiders.Count);
        foreach (var def in registeredSpiders)
        {
            registeredBySpiderId[def.SpiderId] = def;
        }

        foreach (var declared in manifest.Spiders)
        {
            if (!registeredBySpiderId.TryGetValue(declared.Id, out var actual))
            {
                return $"Manifest declares Spider '{declared.Id}', but assembly did not register it.";
            }

            if (actual.PackageVersion != expectedVersionKey)
            {
                return $"Registered Spider '{declared.Id}' carries version '{actual.PackageVersion}' instead of authoritative '{expectedVersionKey}'.";
            }

            var actualOps = new HashSet<string>(actual.Operations.Select(static o => o.OperationId), StringComparer.Ordinal);
            var declaredOps = new HashSet<string>(declared.Operations, StringComparer.Ordinal);
            if (!actualOps.SetEquals(declaredOps))
            {
                return $"Manifest operations [{string.Join(", ", declaredOps.Order(StringComparer.Ordinal))}] for Spider '{declared.Id}' do not match registered operations [{string.Join(", ", actualOps.Order(StringComparer.Ordinal))}].";
            }

            var actualHandlers = new HashSet<string>(actual.Handlers.Select(static h => h.HandlerId), StringComparer.Ordinal);
            var declaredHandlers = new HashSet<string>(declared.Handlers, StringComparer.Ordinal);
            if (!actualHandlers.SetEquals(declaredHandlers))
            {
                return $"Manifest handlers [{string.Join(", ", declaredHandlers.Order(StringComparer.Ordinal))}] for Spider '{declared.Id}' do not match registered handlers [{string.Join(", ", actualHandlers.Order(StringComparer.Ordinal))}].";
            }
        }

        foreach (var actual in registeredSpiders)
        {
            if (!manifestBySpiderId.ContainsKey(actual.SpiderId))
            {
                return $"Assembly registered undeclared Spider '{actual.SpiderId}' missing from spider.json.";
            }
        }

        return null;
    }

    private static PluginVersionRecord CreateValidationFailedRecord(
        string artifactPath,
        DateTimeOffset timestamp,
        string reason,
        SpiderPackageManifest? manifest = null)
    {
        var fallbackManifest = manifest ?? new SpiderPackageManifest(
            ManifestVersion: 0,
            PackageId: "invalid.package",
            Version: "0.0.0",
            SdkVersion: "0.0.0",
            Runtime: "invalid",
            EntryAssembly: "invalid.dll",
            EntryType: "Invalid",
            Spiders: Array.Empty<SpiderManifestEntry>(),
            Capabilities: Array.Empty<string>());

        var key = new PackageVersionKey(
            string.IsNullOrWhiteSpace(fallbackManifest.PackageId) ? "invalid.package" : fallbackManifest.PackageId,
            string.IsNullOrWhiteSpace(fallbackManifest.Version) ? "0.0.0" : fallbackManifest.Version,
            "validation-failed");

        return new PluginVersionRecord(
            key,
            PluginVersionState.ValidationFailed,
            fallbackManifest,
            artifactPath,
            timestamp,
            timestamp,
            FailureReason: reason);
    }

    internal enum DetachOutcome
    {
        AlreadyUnloaded = 0,
        ActiveLeasesPreventUnload = 1,
        DetachedPendingVerification = 2,
    }

    private enum DetachStatus
    {
        NotLoaded = 0,
        ActiveLeasesPreventUnload = 1,
        Detached = 2,
    }

    /// <summary>
    /// Ref-counted per-key async mutex that removes idle entries on release so lock maps never leak unboundedly.
    /// </summary>
    private sealed class KeyedAsyncLock<TKey>
        where TKey : notnull
    {
        private readonly Lock _mapGate = new();
        private readonly Dictionary<TKey, RefCountedSemaphore> _locks = new();

        public async ValueTask<Releaser> AcquireAsync(TKey key, CancellationToken ct)
        {
            RefCountedSemaphore entry;
            lock (_mapGate)
            {
                if (!_locks.TryGetValue(key, out entry!))
                {
                    entry = new RefCountedSemaphore();
                    _locks[key] = entry;
                }

                entry.RefCount++;
            }

            try
            {
                await entry.Semaphore.WaitAsync(ct).ConfigureAwait(false);
                return new Releaser(this, key, entry);
            }
            catch
            {
                DecrementAndCleanup(key, entry);
                throw;
            }
        }

        private void Release(TKey key, RefCountedSemaphore entry)
        {
            entry.Semaphore.Release();
            DecrementAndCleanup(key, entry);
        }

        private void DecrementAndCleanup(TKey key, RefCountedSemaphore entry)
        {
            SemaphoreSlim? toDispose = null;
            lock (_mapGate)
            {
                entry.RefCount--;
                if (entry.RefCount == 0 && _locks.TryGetValue(key, out var current) && ReferenceEquals(current, entry))
                {
                    _locks.Remove(key);
                    toDispose = entry.Semaphore;
                }
            }

            toDispose?.Dispose();
        }

        internal sealed class RefCountedSemaphore
        {
            public SemaphoreSlim Semaphore { get; } = new(1, 1);
            public int RefCount;
        }

        public readonly struct Releaser : IDisposable
        {
            private readonly KeyedAsyncLock<TKey> _owner;
            private readonly TKey _key;
            private readonly RefCountedSemaphore _entry;

            internal Releaser(KeyedAsyncLock<TKey> owner, TKey key, RefCountedSemaphore entry)
            {
                _owner = owner;
                _key = key;
                _entry = entry;
            }

            public void Dispose() => _owner.Release(_key, _entry);
        }
    }
}
