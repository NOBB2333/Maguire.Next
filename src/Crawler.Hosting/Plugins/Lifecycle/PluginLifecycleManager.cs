using Crawler.Abstractions.Identifiers;
using Crawler.Abstractions.Ports;
using Crawler.Abstractions.StateMachines;
using Crawler.Hosting.Plugins.Loading;
using Crawler.Hosting.Plugins.Packaging;
using Crawler.Hosting.Plugins.Registry;

namespace Crawler.Hosting.Plugins.Lifecycle;

/// <summary>
/// Authoritative lifecycle manager and formal <see cref="IPluginRegistry"/> implementation enforcing
/// <see cref="PluginStateMachine"/> transitions, atomic route activation, multi-version &amp; multi-spider coexistence with
/// <c>GracefulDrain</c>, <c>Freeze</c> pin/artifact retention, Run version pinning, rollback, atomic persist-before-delete,
/// and honest cooperative ALC unloading (Design 05 §1–§3, Design 06 §1–§2).
/// </summary>
public sealed class PluginLifecycleManager : IPluginRegistry, IDisposable
{
    private readonly CollectibleAlcPluginLoader _loader;
    private readonly SpiderPackageStagingInstaller _installer;
    private readonly FileBackedPluginStateStore? _stateStore;
    private readonly TimeProvider _timeProvider;
    private readonly SemaphoreSlim _gate = new(1, 1);

    private readonly Dictionary<PackageVersionKey, PluginVersionEntry> _versions = new();
    private readonly Dictionary<SpiderId, PluginRouteEntry> _defaultRoutes = new();
    private readonly Dictionary<RunId, RunPackagePin> _runPins = new();
    private long _routeRevision;

    /// <summary>
    /// Initializes a <see cref="PluginLifecycleManager"/>.
    /// </summary>
    public PluginLifecycleManager(
        CollectibleAlcPluginLoader loader,
        SpiderPackageStagingInstaller installer,
        FileBackedPluginStateStore? stateStore = null,
        TimeProvider? timeProvider = null)
    {
        ArgumentNullException.ThrowIfNull(loader);
        ArgumentNullException.ThrowIfNull(installer);

        _loader = loader;
        _installer = installer;
        _stateStore = stateStore;
        _timeProvider = timeProvider ?? TimeProvider.System;
    }

    /// <summary>Gets the underlying collectible ALC loader.</summary>
    public CollectibleAlcPluginLoader Loader => _loader;

    /// <summary>Gets the underlying atomic staging installer.</summary>
    public SpiderPackageStagingInstaller Installer => _installer;

    /// <summary>
    /// Loads previously persisted formal plugin registry state from the configured <see cref="FileBackedPluginStateStore"/>.
    /// </summary>
    public async ValueTask InitializeFromStoreAsync(CancellationToken ct = default)
    {
        if (_stateStore is null)
        {
            return;
        }

        await _gate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            var snapshot = await _stateStore.LoadAsync(ct).ConfigureAwait(false);
            _versions.Clear();
            _defaultRoutes.Clear();
            _runPins.Clear();
            _routeRevision = snapshot.RouteRevision;

            foreach (var record in snapshot.Versions)
            {
                _versions[record.VersionKey] = new PluginVersionEntry(record, Array.Empty<SpiderDefinition>());
            }

            foreach (var route in snapshot.Routes)
            {
                _defaultRoutes[route.SpiderId] = route;
            }

            foreach (var pin in snapshot.RunPins)
            {
                _runPins[pin.RunId] = pin;
            }
        }
        finally
        {
            _gate.Release();
        }
    }

    /// <summary>
    /// Atomically stages, validates, hashes, and registers a formal Spider Package from a directory or <c>.spider</c> ZIP archive
    /// into <see cref="PluginVersionState.Validated"/> state. Rejects development versions (<c>dev.*</c>) so they never pollute
    /// the formal registry (Design 05 §1).
    /// </summary>
    public async ValueTask<PluginVersionRecord> RegisterVersionAsync(string sourcePath, CancellationToken ct = default)
    {
        var (record, _) = await RegisterVersionDetailedAsync(sourcePath, ct).ConfigureAwait(false);
        return record;
    }

    /// <summary>
    /// Stages and registers a formal Spider Package, returning both the authoritative record and whether it was newly registered.
    /// </summary>
    public async ValueTask<(PluginVersionRecord Record, bool WasNewlyRegistered)> RegisterVersionDetailedAsync(
        string sourcePath,
        CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(sourcePath);

        var installed = await _installer.InstallAsync(sourcePath, ct).ConfigureAwait(false);
        return await RegisterInstalledVersionDetailedAsync(installed, ct).ConfigureAwait(false);
    }

    /// <summary>
    /// Registers an already-staged <see cref="InstalledSpiderPackage"/> in the formal registry without re-staging.
    /// Rejects development versions (<c>dev.*</c>) so they never pollute the formal registry (Design 05 §1).
    /// </summary>
    public async ValueTask<PluginVersionRecord> RegisterInstalledVersionAsync(
        InstalledSpiderPackage installed,
        CancellationToken ct = default)
    {
        var (record, _) = await RegisterInstalledVersionDetailedAsync(installed, ct).ConfigureAwait(false);
        return record;
    }

    /// <summary>
    /// Registers an already-staged <see cref="InstalledSpiderPackage"/> and reports whether it was newly added.
    /// </summary>
    public async ValueTask<(PluginVersionRecord Record, bool WasNewlyRegistered)> RegisterInstalledVersionDetailedAsync(
        InstalledSpiderPackage installed,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(installed);

        if (installed.IsDevelopmentPackage)
        {
            throw new InvalidOperationException(
                $"Development package '{installed.VersionKey}' cannot be registered in the formal plugin registry (Design 05 §1). Use DevelopmentSessionManager instead.");
        }

        await _gate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            // Enforce official immutability inside in-memory registry (case-insensitively on packageId/version too).
            foreach (var existingKey in _versions.Keys)
            {
                if (string.Equals(existingKey.PackageId, installed.VersionKey.PackageId, StringComparison.OrdinalIgnoreCase) &&
                    string.Equals(existingKey.Version, installed.VersionKey.Version, StringComparison.OrdinalIgnoreCase))
                {
                    if (!string.Equals(existingKey.PackageId, installed.VersionKey.PackageId, StringComparison.Ordinal) ||
                        !string.Equals(existingKey.Version, installed.VersionKey.Version, StringComparison.Ordinal))
                    {
                        throw new InvalidOperationException(
                            $"Case-colliding package '{installed.VersionKey.PackageId}@{installed.VersionKey.Version}' conflicts with registered '{existingKey.PackageId}@{existingKey.Version}'.");
                    }

                    if (!string.Equals(existingKey.ContentHash, installed.VersionKey.ContentHash, StringComparison.Ordinal))
                    {
                        throw new InvalidOperationException(
                            $"Package '{installed.VersionKey.PackageId}' version '{installed.VersionKey.Version}' is already registered with hash '{existingKey.ContentHash}' (attempted '{installed.VersionKey.ContentHash}').");
                    }
                }
            }

            if (_versions.TryGetValue(installed.VersionKey, out var existingEntry))
            {
                return (existingEntry.Record, false);
            }

            var now = _timeProvider.GetUtcNow();
            var validatedState = PluginStateMachine.Transition(PluginVersionState.Discovered, PluginVersionState.Validated);

            var record = new PluginVersionRecord(
                installed.VersionKey,
                validatedState,
                installed.Manifest,
                installed.InstalledDirectory,
                now,
                now);

            var checkpoint = CaptureInMemoryStateLocked();
            _versions[installed.VersionKey] = new PluginVersionEntry(record, Array.Empty<SpiderDefinition>());
            await PersistOrRollbackLockedAsync(checkpoint, ct).ConfigureAwait(false);
            return (record, true);
        }
        finally
        {
            _gate.Release();
        }
    }

    /// <summary>
    /// Loads a <see cref="PluginVersionState.Validated"/> or retained-on-disk <see cref="PluginVersionState.Unloaded"/>
    /// package version into an isolated collectible ALC and self-checks its registrations (Design 06 §2).
    /// </summary>
    public async ValueTask<PluginLoadResult> LoadVersionAsync(PackageVersionKey versionKey, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(versionKey);

        PluginVersionRecord current;
        await _gate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            current = GetRequiredVersionLocked(versionKey).Record;
            if (current.State is PluginVersionState.Loaded or PluginVersionState.Active or PluginVersionState.Draining or PluginVersionState.Frozen)
            {
                if (_loader.TryGetActiveHandle(versionKey, out var activeHandle) && activeHandle is not null)
                {
                    return new PluginLoadResult(true, current, activeHandle.Definitions);
                }

                // Cold-boot / cross-process reload: state restored from disk while process ALC is not yet loaded.
            }
            else if (!PluginStateMachine.CanTransition(current.State, PluginVersionState.Loaded))
            {
                throw new InvalidStateTransitionException(
                    nameof(PluginVersionState),
                    current.State.ToString(),
                    PluginVersionState.Loaded.ToString());
            }
        }
        finally
        {
            _gate.Release();
        }

        var loadResult = await _loader.LoadAsync(current, ct).ConfigureAwait(false);

        await _gate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            var entry = GetRequiredVersionLocked(versionKey);
            var now = _timeProvider.GetUtcNow();
            var checkpoint = CaptureInMemoryStateLocked();

            if (!loadResult.Succeeded)
            {
                // Strictly follow PluginStateMachine transitions on failure (OC-06):
                // Validated/Unloaded -> LoadFailed; cold-boot Active/Draining -> Frozen (+ drop stale routes); Loaded/Frozen keep valid state with FailureReason.
                PluginVersionState nextState;
                if (PluginStateMachine.CanTransition(entry.Record.State, PluginVersionState.LoadFailed))
                {
                    nextState = PluginStateMachine.Transition(entry.Record.State, PluginVersionState.LoadFailed);
                }
                else if (PluginStateMachine.CanTransition(entry.Record.State, PluginVersionState.Frozen))
                {
                    nextState = PluginStateMachine.Transition(entry.Record.State, PluginVersionState.Frozen);
                    RemoveDefaultRoutesForVersionLocked(versionKey);
                }
                else
                {
                    nextState = entry.Record.State;
                    RemoveDefaultRoutesForVersionLocked(versionKey);
                }

                var failedRecord = entry.Record with
                {
                    State = nextState,
                    UpdatedAtUtc = now,
                    FailureReason = loadResult.ErrorMessage,
                };
                _versions[versionKey] = new PluginVersionEntry(failedRecord, Array.Empty<SpiderDefinition>());
                await PersistOrRollbackLockedAsync(checkpoint, ct).ConfigureAwait(false);
                return new PluginLoadResult(false, failedRecord, Array.Empty<SpiderDefinition>(), loadResult.ErrorMessage);
            }

            var targetState = PluginStateMachine.CanTransition(entry.Record.State, PluginVersionState.Loaded)
                ? PluginStateMachine.Transition(entry.Record.State, PluginVersionState.Loaded)
                : entry.Record.State;

            var updatedRecord = entry.Record with
            {
                State = targetState,
                UpdatedAtUtc = now,
                FailureReason = null,
            };

            _versions[versionKey] = new PluginVersionEntry(updatedRecord, loadResult.Spiders);
            await PersistOrRollbackLockedAsync(checkpoint, ct).ConfigureAwait(false);
            return new PluginLoadResult(true, updatedRecord, loadResult.Spiders);
        }
        finally
        {
            _gate.Release();
        }
    }

    /// <summary>
    /// Atomically activates a loaded and self-checked package version as the default route for its Spiders (Design 06 §2).
    /// A prior active version transitions to <see cref="PluginVersionState.Draining"/> (or <see cref="PluginVersionState.Frozen"/>
    /// on <paramref name="exclusiveSwitch"/>) ONLY when zero remaining Spider default routes point to it (preventing orphaned Spiders, OC-06).
    /// </summary>
    public async ValueTask<PluginVersionRecord> ActivateVersionAsync(
        PackageVersionKey versionKey,
        bool exclusiveSwitch = false,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(versionKey);

        if (SpiderManifestValidator.IsDevelopmentVersion(versionKey.Version))
        {
            throw new InvalidOperationException(
                $"Development package version '{versionKey}' cannot be activated in the formal registry.");
        }

        await _gate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            var entry = GetRequiredVersionLocked(versionKey);
            if (!_loader.TryGetActiveHandle(versionKey, out var activeHandle) || activeHandle is null)
            {
                throw new InvalidOperationException(
                    $"Package version '{versionKey}' must be loaded and self-checked before activation (Design 06 §2).");
            }

            if (entry.Record.State != PluginVersionState.Active)
            {
                _ = PluginStateMachine.Transition(entry.Record.State, PluginVersionState.Active);
            }

            var spiderIds = activeHandle.Definitions.Select(static d => d.SpiderId).ToList();
            var spiderIdSet = new HashSet<SpiderId>(spiderIds);
            var priorActiveVersions = new HashSet<PackageVersionKey>();
            foreach (var spiderId in spiderIds)
            {
                if (_defaultRoutes.TryGetValue(spiderId, out var existingRoute) &&
                    existingRoute.VersionKey != versionKey)
                {
                    priorActiveVersions.Add(existingRoute.VersionKey);
                }
            }

            if (exclusiveSwitch)
            {
                foreach (var priorKey in priorActiveVersions)
                {
                    var remainingRoutesOnPrior = _defaultRoutes.Values
                        .Where(r => r.VersionKey == priorKey && !spiderIdSet.Contains(r.SpiderId))
                        .Select(static r => r.SpiderId.Value)
                        .ToList();
                    if (remainingRoutesOnPrior.Count > 0)
                    {
                        throw new InvalidOperationException(
                            $"Exclusive activation of '{versionKey}' blocked: prior version '{priorKey}' still actively serves unrelated Spider(s) [{string.Join(", ", remainingRoutesOnPrior)}].");
                    }

                    var activeRuns = GetActiveRunIdsForVersionLocked(priorKey);
                    if (activeRuns.Count > 0)
                    {
                        throw new InvalidOperationException(
                            $"Exclusive activation of '{versionKey}' blocked: prior version '{priorKey}' still has active pinned Run(s) [{string.Join(", ", activeRuns)}]. Complete, freeze, or cancel them first (Design 06 §2).");
                    }

                    if (_loader.TryGetActiveHandle(priorKey, out var priorHandle) &&
                        priorHandle is not null &&
                        priorHandle.ActiveExecutionLeases > 0)
                    {
                        throw new InvalidOperationException(
                            $"Exclusive activation of '{versionKey}' blocked: prior version '{priorKey}' has {priorHandle.ActiveExecutionLeases} in-flight execution lease(s).");
                    }
                }
            }

            var now = _timeProvider.GetUtcNow();
            var checkpoint = CaptureInMemoryStateLocked();

            _routeRevision++;
            foreach (var spiderId in spiderIds)
            {
                _defaultRoutes[spiderId] = new PluginRouteEntry(spiderId, versionKey, _routeRevision, now);
            }

            // Transition a prior version ONLY when ZERO remaining default routes point to it (prevents multi-spider orphaning).
            foreach (var priorKey in priorActiveVersions)
            {
                var stillHasActiveRoute = _defaultRoutes.Values.Any(r => r.VersionKey == priorKey);
                if (!stillHasActiveRoute &&
                    _versions.TryGetValue(priorKey, out var priorEntry) &&
                    priorEntry.Record.State == PluginVersionState.Active)
                {
                    var priorTargetState = exclusiveSwitch
                        ? PluginVersionState.Frozen
                        : PluginVersionState.Draining;
                    var transitioned = PluginStateMachine.Transition(priorEntry.Record.State, priorTargetState);
                    _versions[priorKey] = priorEntry with
                    {
                        Record = priorEntry.Record with { State = transitioned, UpdatedAtUtc = now },
                    };

                    if (exclusiveSwitch)
                    {
                        FreezeActivePinsForVersionLocked(priorKey, now);
                    }
                }
            }

            var activatedState = entry.Record.State == PluginVersionState.Active
                ? PluginVersionState.Active
                : PluginStateMachine.Transition(entry.Record.State, PluginVersionState.Active);

            var activatedRecord = entry.Record with
            {
                State = activatedState,
                UpdatedAtUtc = now,
                FailureReason = null,
            };

            _versions[versionKey] = entry with
            {
                Record = activatedRecord,
                Definitions = activeHandle.Definitions,
            };

            await PersistOrRollbackLockedAsync(checkpoint, ct).ConfigureAwait(false);
            return activatedRecord;
        }
        finally
        {
            _gate.Release();
        }
    }

    /// <inheritdoc />
    public ValueTask<PluginVersionRecord> ActivateAsync(PackageVersionKey versionKey, CancellationToken ct = default) =>
        ActivateVersionAsync(versionKey, exclusiveSwitch: false, ct);

    /// <summary>
    /// Transitions a package version into <see cref="PluginVersionState.Draining"/> (<c>GracefulDrain</c>):
    /// removes it from default routes for new Runs/Invocations while allowing pinned Runs and their derived child tasks to finish.
    /// </summary>
    public async ValueTask<PluginVersionRecord> DrainVersionAsync(PackageVersionKey versionKey, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(versionKey);

        await _gate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            var entry = GetRequiredVersionLocked(versionKey);
            var nextState = PluginStateMachine.Transition(entry.Record.State, PluginVersionState.Draining);
            var now = _timeProvider.GetUtcNow();
            var checkpoint = CaptureInMemoryStateLocked();

            RemoveDefaultRoutesForVersionLocked(versionKey);

            var updated = entry.Record with { State = nextState, UpdatedAtUtc = now };
            _versions[versionKey] = entry with { Record = updated };

            await PersistOrRollbackLockedAsync(checkpoint, ct).ConfigureAwait(false);
            return updated;
        }
        finally
        {
            _gate.Release();
        }
    }

    /// <inheritdoc />
    public ValueTask<PluginVersionRecord> DrainAsync(PackageVersionKey versionKey, CancellationToken ct = default) =>
        DrainVersionAsync(versionKey, ct);

    /// <summary>
    /// Transitions an active or draining package version to <see cref="PluginVersionState.Frozen"/>,
    /// halting new task claims, freezing active Run pins for this version so memory may be unloaded once in-flight
    /// execution leases finish, and retaining the immutable disk artifact for later recovery (Design 06 §2, OC-06).
    /// </summary>
    public async ValueTask<PluginVersionRecord> FreezeVersionAsync(PackageVersionKey versionKey, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(versionKey);

        await _gate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            var entry = GetRequiredVersionLocked(versionKey);
            var nextState = PluginStateMachine.Transition(entry.Record.State, PluginVersionState.Frozen);
            var now = _timeProvider.GetUtcNow();
            var checkpoint = CaptureInMemoryStateLocked();

            RemoveDefaultRoutesForVersionLocked(versionKey);
            FreezeActivePinsForVersionLocked(versionKey, now);

            var updated = entry.Record with { State = nextState, UpdatedAtUtc = now };
            _versions[versionKey] = entry with { Record = updated };

            await PersistOrRollbackLockedAsync(checkpoint, ct).ConfigureAwait(false);
            return updated;
        }
        finally
        {
            _gate.Release();
        }
    }

    /// <inheritdoc />
    public ValueTask<PluginVersionRecord> FreezeAsync(PackageVersionKey versionKey, CancellationToken ct = default) =>
        FreezeVersionAsync(versionKey, ct);

    /// <summary>
    /// Rolls back the default route for <paramref name="spiderId"/> to a previously loaded <paramref name="targetVersionKey"/>
    /// without silently migrating already-pinned running Runs or orphaning other Spiders served by the superseded version (Design 06 §2, OC-06).
    /// </summary>
    public async ValueTask<PluginVersionRecord> RollbackDefaultRouteAsync(
        SpiderId spiderId,
        PackageVersionKey targetVersionKey,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(targetVersionKey);
        if (!spiderId.IsValid)
        {
            throw new ArgumentException("SpiderId must be valid.", nameof(spiderId));
        }

        await _gate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            var targetEntry = GetRequiredVersionLocked(targetVersionKey);
            if (!_loader.TryGetActiveHandle(targetVersionKey, out var targetHandle) || targetHandle is null)
            {
                throw new InvalidOperationException(
                    $"Rollback target '{targetVersionKey}' must be loaded in memory before switching default route.");
            }

            var containsSpider = targetHandle.Definitions.Any(d => d.SpiderId == spiderId);
            if (!containsSpider)
            {
                throw new InvalidOperationException(
                    $"Rollback target '{targetVersionKey}' does not register Spider '{spiderId}'.");
            }

            var now = _timeProvider.GetUtcNow();
            var checkpoint = CaptureInMemoryStateLocked();

            PackageVersionKey? supersededKey = null;
            if (_defaultRoutes.TryGetValue(spiderId, out var currentRoute) &&
                currentRoute.VersionKey != targetVersionKey)
            {
                supersededKey = currentRoute.VersionKey;
            }

            var targetState = targetEntry.Record.State == PluginVersionState.Active
                ? PluginVersionState.Active
                : PluginStateMachine.Transition(targetEntry.Record.State, PluginVersionState.Active);

            _routeRevision++;
            _defaultRoutes[spiderId] = new PluginRouteEntry(spiderId, targetVersionKey, _routeRevision, now);

            // Transition superseded version to Draining ONLY if no remaining default routes still point to it.
            if (supersededKey is not null &&
                !_defaultRoutes.Values.Any(r => r.VersionKey == supersededKey) &&
                _versions.TryGetValue(supersededKey, out var currentEntry) &&
                currentEntry.Record.State == PluginVersionState.Active)
            {
                var drained = PluginStateMachine.Transition(currentEntry.Record.State, PluginVersionState.Draining);
                _versions[supersededKey] = currentEntry with
                {
                    Record = currentEntry.Record with { State = drained, UpdatedAtUtc = now },
                };
            }

            var updatedTarget = targetEntry.Record with { State = targetState, UpdatedAtUtc = now };
            _versions[targetVersionKey] = targetEntry with { Record = updatedTarget };

            await PersistOrRollbackLockedAsync(checkpoint, ct).ConfigureAwait(false);
            return updatedTarget;
        }
        finally
        {
            _gate.Release();
        }
    }

    /// <summary>
    /// Cooperatively unloads a drained, frozen, loaded, or previously unload-failed package version from memory.
    /// Atomically detaches while holding the lifecycle gate BEFORE entering <see cref="PluginVersionState.Unloading"/>
    /// (preventing lease-race state corruption), recovers cleanly to <see cref="PluginVersionState.UnloadFailed"/> on
    /// cancellation, separates memory unloading from disk deletion, and persists state BEFORE deleting disk artifacts (OC-02, OC-06).
    /// </summary>
    public async ValueTask<PluginUnloadResult> UnloadVersionAsync(
        PackageVersionKey versionKey,
        bool deleteArtifactFromDisk = false,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(versionKey);

        string artifactPath;
        bool alreadyUnloadedInLoader;

        await _gate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            var entry = GetRequiredVersionLocked(versionKey);
            artifactPath = entry.Record.ArtifactPath;

            if (deleteArtifactFromDisk)
            {
                var allPinned = GetAllPinnedRunIdsForVersionLocked(versionKey);
                if (allPinned.Count > 0)
                {
                    throw new InvalidOperationException(
                        $"Cannot delete disk artifact for '{versionKey}' while pinned Run(s) [{string.Join(", ", allPinned)}] still reference it for recovery (Design 06 §2).");
                }
            }

            if (entry.Record.State == PluginVersionState.Unloaded)
            {
                if (deleteArtifactFromDisk)
                {
                    var deleteCheckpoint = CaptureInMemoryStateLocked();
                    _versions.Remove(versionKey);
                    await PersistOrRollbackLockedAsync(deleteCheckpoint, ct).ConfigureAwait(false);
                    SpiderPackageStagingInstaller.TryDeleteDirectory(artifactPath);
                }

                return new PluginUnloadResult(true, versionKey, PluginVersionState.Unloaded);
            }

            // Active (non-paused, non-frozen) pins block memory unload; Frozen and Paused pins allow memory-only unload once leases drain.
            var activeRuns = GetActiveRunIdsForVersionLocked(versionKey);
            if (activeRuns.Count > 0)
            {
                throw new InvalidOperationException(
                    $"Cannot unload '{versionKey}' while active Run(s) [{string.Join(", ", activeRuns)}] remain un-paused and un-frozen.");
            }

            // Validate state machine transition BEFORE touching the loader.
            var unloadingState = PluginStateMachine.Transition(entry.Record.State, PluginVersionState.Unloading);

            // Atomically detach while idle BEFORE transitioning to Unloading so a concurrent lease race never bricks state!
            var (detachOutcome, activeLeases) = await _loader.TryBeginUnloadDetachAsync(versionKey, ct).ConfigureAwait(false);
            if (detachOutcome == CollectibleAlcPluginLoader.DetachOutcome.ActiveLeasesPreventUnload)
            {
                throw new InvalidOperationException(
                    $"Cannot unload '{versionKey}' while {activeLeases} execution lease(s) are still active.");
            }

            alreadyUnloadedInLoader = detachOutcome == CollectibleAlcPluginLoader.DetachOutcome.AlreadyUnloaded;
            RemoveDefaultRoutesForVersionLocked(versionKey);

            _versions[versionKey] = entry with
            {
                Record = entry.Record with { State = unloadingState, UpdatedAtUtc = _timeProvider.GetUtcNow() },
            };
        }
        finally
        {
            _gate.Release();
        }

        PluginUnloadResult unloadResult;
        try
        {
            unloadResult = alreadyUnloadedInLoader
                ? new PluginUnloadResult(true, versionKey, PluginVersionState.Unloaded)
                : await _loader.CompleteUnloadVerificationAsync(versionKey, ct).ConfigureAwait(false);
        }
        catch (OperationCanceledException)
        {
            // Never leave version permanently stuck in Unloading on cancellation (OC-02):
            // WeakReference remains in loader._pendingUnloadVerification so operator can retry unload!
            await _gate.WaitAsync(CancellationToken.None).ConfigureAwait(false);
            try
            {
                if (_versions.TryGetValue(versionKey, out var stuckEntry) &&
                    stuckEntry.Record.State == PluginVersionState.Unloading)
                {
                    var cancelledState = PluginStateMachine.Transition(PluginVersionState.Unloading, PluginVersionState.UnloadFailed);
                    var checkpoint = CaptureInMemoryStateLocked();
                    _versions[versionKey] = stuckEntry with
                    {
                        Record = stuckEntry.Record with
                        {
                            State = cancelledState,
                            UpdatedAtUtc = _timeProvider.GetUtcNow(),
                            FailureReason = "Unload verification was cancelled before GC reclamation completed; retry unload.",
                        },
                    };
                    await PersistOrRollbackLockedAsync(checkpoint, CancellationToken.None).ConfigureAwait(false);
                }
            }
            finally
            {
                _gate.Release();
            }

            throw;
        }

        // Commit terminal unload outcome using CancellationToken.None so state never diverges after verification.
        await _gate.WaitAsync(CancellationToken.None).ConfigureAwait(false);
        try
        {
            var entry = GetRequiredVersionLocked(versionKey);
            var finalState = PluginStateMachine.Transition(entry.Record.State, unloadResult.ResultingState);
            var now = _timeProvider.GetUtcNow();
            var checkpoint = CaptureInMemoryStateLocked();

            var updated = entry.Record with
            {
                State = finalState,
                UpdatedAtUtc = now,
                FailureReason = unloadResult.Succeeded ? null : unloadResult.ErrorMessage,
            };

            var shouldDeleteArtifact = false;
            if (unloadResult.Succeeded && deleteArtifactFromDisk)
            {
                var remainingPinned = GetAllPinnedRunIdsForVersionLocked(versionKey);
                if (remainingPinned.Count > 0)
                {
                    _versions[versionKey] = entry with { Record = updated };
                    await PersistOrRollbackLockedAsync(checkpoint, CancellationToken.None).ConfigureAwait(false);
                    throw new InvalidOperationException(
                        $"Cannot delete disk artifact for '{versionKey}' because pinned Run(s) [{string.Join(", ", remainingPinned)}] appeared concurrently.");
                }

                // Persist state removal BEFORE deleting artifact on disk so crash/failure never leaves dangling records (OC-06).
                _versions.Remove(versionKey);
                shouldDeleteArtifact = true;
            }
            else
            {
                _versions[versionKey] = entry with { Record = updated };
            }

            await PersistOrRollbackLockedAsync(checkpoint, CancellationToken.None).ConfigureAwait(false);

            if (shouldDeleteArtifact)
            {
                SpiderPackageStagingInstaller.TryDeleteDirectory(artifactPath);
            }

            return new PluginUnloadResult(unloadResult.Succeeded, versionKey, finalState, unloadResult.ErrorMessage);
        }
        finally
        {
            _gate.Release();
        }
    }

    /// <inheritdoc />
    public ValueTask<PluginUnloadResult> UnloadAsync(PackageVersionKey versionKey, CancellationToken ct = default) =>
        UnloadVersionAsync(versionKey, deleteArtifactFromDisk: false, ct);

    /// <inheritdoc />
    public async ValueTask<PluginVersionRecord?> GetVersionAsync(PackageVersionKey versionKey, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(versionKey);
        await _gate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            return _versions.TryGetValue(versionKey, out var entry) ? entry.Record : null;
        }
        finally
        {
            _gate.Release();
        }
    }

    /// <inheritdoc />
    public async ValueTask<IReadOnlyList<PluginVersionRecord>> ListVersionsAsync(
        string? packageId = null,
        CancellationToken ct = default)
    {
        await _gate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            IEnumerable<PluginVersionRecord> query = _versions.Values.Select(static e => e.Record);
            if (!string.IsNullOrWhiteSpace(packageId))
            {
                query = query.Where(r => string.Equals(r.VersionKey.PackageId, packageId, StringComparison.Ordinal));
            }

            return query
                .OrderBy(static r => r.VersionKey.PackageId, StringComparer.Ordinal)
                .ThenBy(static r => r.VersionKey.Version, StringComparer.Ordinal)
                .ThenBy(static r => r.VersionKey.ContentHash, StringComparer.Ordinal)
                .ToArray();
        }
        finally
        {
            _gate.Release();
        }
    }

    /// <inheritdoc />
    public async ValueTask<PluginVersionRecord?> GetActiveVersionAsync(SpiderId spiderId, CancellationToken ct = default)
    {
        if (!spiderId.IsValid)
        {
            return null;
        }

        await _gate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            if (_defaultRoutes.TryGetValue(spiderId, out var route) &&
                _versions.TryGetValue(route.VersionKey, out var entry) &&
                entry.Record.State == PluginVersionState.Active)
            {
                return entry.Record;
            }

            return null;
        }
        finally
        {
            _gate.Release();
        }
    }

    /// <summary>
    /// Lists all active Spider default route entries.
    /// </summary>
    public async ValueTask<IReadOnlyList<PluginRouteEntry>> ListActiveRoutesAsync(CancellationToken ct = default)
    {
        await _gate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            return _defaultRoutes.Values
                .OrderBy(static r => r.SpiderId.Value, StringComparer.Ordinal)
                .ToArray();
        }
        finally
        {
            _gate.Release();
        }
    }

    /// <summary>
    /// Pins <paramref name="runId"/> to an explicit registered <paramref name="versionKey"/>.
    /// </summary>
    public async ValueTask<RunPackagePin> PinRunAsync(
        RunId runId,
        PackageVersionKey versionKey,
        PluginPinStatus status = PluginPinStatus.Active,
        CancellationToken ct = default)
    {
        if (!runId.IsValid)
        {
            throw new ArgumentException("RunId must be valid.", nameof(runId));
        }

        ArgumentNullException.ThrowIfNull(versionKey);

        await _gate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            var entry = GetRequiredVersionLocked(versionKey);
            if (PluginStateMachine.IsTerminal(entry.Record.State))
            {
                throw new InvalidOperationException(
                    $"Cannot pin Run '{runId}' to terminal/failed version '{versionKey}' ({entry.Record.State}).");
            }

            if (_runPins.TryGetValue(runId, out var existing) && existing.VersionKey != versionKey)
            {
                throw new InvalidOperationException(
                    $"Run '{runId}' is already pinned to '{existing.VersionKey}' and cannot be silently migrated to '{versionKey}' (Design 06 §2).");
            }

            var now = _timeProvider.GetUtcNow();
            var checkpoint = CaptureInMemoryStateLocked();
            var pin = new RunPackagePin(runId, versionKey, status, existing?.PinnedAtUtc ?? now, now);
            _runPins[runId] = pin;
            await PersistOrRollbackLockedAsync(checkpoint, ct).ConfigureAwait(false);
            return pin;
        }
        finally
        {
            _gate.Release();
        }
    }

    /// <summary>
    /// Atomically pins a new Run to the current active default route version of <paramref name="spiderId"/>.
    /// </summary>
    public async ValueTask<RunPackagePin> PinNewRunToDefaultRouteAsync(
        RunId runId,
        SpiderId spiderId,
        CancellationToken ct = default)
    {
        if (!runId.IsValid)
        {
            throw new ArgumentException("RunId must be valid.", nameof(runId));
        }

        if (!spiderId.IsValid)
        {
            throw new ArgumentException("SpiderId must be valid.", nameof(spiderId));
        }

        await _gate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            if (!_defaultRoutes.TryGetValue(spiderId, out var route) ||
                !_versions.TryGetValue(route.VersionKey, out var entry) ||
                entry.Record.State != PluginVersionState.Active)
            {
                throw new InvalidOperationException($"No active package version is routed for Spider '{spiderId}'.");
            }

            if (_runPins.TryGetValue(runId, out var existing) && existing.VersionKey != route.VersionKey)
            {
                throw new InvalidOperationException(
                    $"Run '{runId}' is already pinned to '{existing.VersionKey}'.");
            }

            var now = _timeProvider.GetUtcNow();
            var checkpoint = CaptureInMemoryStateLocked();
            var pin = new RunPackagePin(runId, route.VersionKey, PluginPinStatus.Active, existing?.PinnedAtUtc ?? now, now);
            _runPins[runId] = pin;
            await PersistOrRollbackLockedAsync(checkpoint, ct).ConfigureAwait(false);
            return pin;
        }
        finally
        {
            _gate.Release();
        }
    }

    /// <summary>
    /// Marks a pinned Run as paused so its version may be frozen and unloaded from memory while retaining disk artifacts.
    /// </summary>
    public async ValueTask<RunPackagePin> MarkRunPausedAsync(RunId runId, CancellationToken ct = default)
    {
        await _gate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            if (!_runPins.TryGetValue(runId, out var pin))
            {
                throw new KeyNotFoundException($"Run '{runId}' is not pinned in the plugin registry.");
            }

            var checkpoint = CaptureInMemoryStateLocked();
            var updated = pin with { Status = PluginPinStatus.Paused, UpdatedAtUtc = _timeProvider.GetUtcNow() };
            _runPins[runId] = updated;
            await PersistOrRollbackLockedAsync(checkpoint, ct).ConfigureAwait(false);
            return updated;
        }
        finally
        {
            _gate.Release();
        }
    }

    /// <summary>
    /// Marks a paused or frozen pinned Run as active again once its pinned package version is loaded and executable.
    /// </summary>
    public async ValueTask<RunPackagePin> MarkRunResumedAsync(RunId runId, CancellationToken ct = default)
    {
        await _gate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            if (!_runPins.TryGetValue(runId, out var pin))
            {
                throw new KeyNotFoundException($"Run '{runId}' is not pinned in the plugin registry.");
            }

            var entry = GetRequiredVersionLocked(pin.VersionKey);
            if (entry.Record.State is not (PluginVersionState.Active or PluginVersionState.Draining))
            {
                throw new InvalidOperationException(
                    $"Cannot resume Run '{runId}': pinned version '{pin.VersionKey}' is in state '{entry.Record.State}' (reload and activate first).");
            }

            if (!_loader.TryGetActiveHandle(pin.VersionKey, out _))
            {
                throw new InvalidOperationException(
                    $"Cannot resume Run '{runId}': pinned version '{pin.VersionKey}' is not loaded in memory.");
            }

            var checkpoint = CaptureInMemoryStateLocked();
            var updated = pin with { Status = PluginPinStatus.Active, UpdatedAtUtc = _timeProvider.GetUtcNow() };
            _runPins[runId] = updated;
            await PersistOrRollbackLockedAsync(checkpoint, ct).ConfigureAwait(false);
            return updated;
        }
        finally
        {
            _gate.Release();
        }
    }

    /// <summary>
    /// Removes the pin for a completed or cancelled Run.
    /// </summary>
    public async ValueTask UnpinRunAsync(RunId runId, CancellationToken ct = default)
    {
        await _gate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            if (_runPins.ContainsKey(runId))
            {
                var checkpoint = CaptureInMemoryStateLocked();
                _runPins.Remove(runId);
                await PersistOrRollbackLockedAsync(checkpoint, ct).ConfigureAwait(false);
            }
        }
        finally
        {
            _gate.Release();
        }
    }

    /// <summary>
    /// Gets the current pin record for <paramref name="runId"/>, if any.
    /// </summary>
    public async ValueTask<RunPackagePin?> GetRunPinAsync(RunId runId, CancellationToken ct = default)
    {
        await _gate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            return _runPins.TryGetValue(runId, out var pin) ? pin : null;
        }
        finally
        {
            _gate.Release();
        }
    }

    /// <summary>
    /// Attempts to acquire a reference-counted <see cref="PluginExecutionLease"/> for the exact pinned version of <paramref name="runId"/>.
    /// Succeeds for both <see cref="PluginVersionState.Active"/> and <see cref="PluginVersionState.Draining"/> versions
    /// (allowing necessary derived child tasks during <c>GracefulDrain</c>), and refuses <see cref="PluginVersionState.Frozen"/>
    /// or unloaded versions (Design 06 §2).
    /// </summary>
    public async ValueTask<PluginExecutionLease?> TryAcquireRunExecutionLeaseAsync(
        RunId runId,
        CancellationToken ct = default)
    {
        await _gate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            if (!_runPins.TryGetValue(runId, out var pin) || pin.Status != PluginPinStatus.Active)
            {
                return null;
            }

            if (!_versions.TryGetValue(pin.VersionKey, out var entry))
            {
                return null;
            }

            if (entry.Record.State is not (PluginVersionState.Active or PluginVersionState.Draining))
            {
                return null;
            }

            return _loader.TryAcquireExecutionLease(pin.VersionKey, out var lease) ? lease : null;
        }
        finally
        {
            _gate.Release();
        }
    }

    /// <summary>
    /// Resolves a registered package version by <paramref name="packageId"/>, <paramref name="version"/>, and optional <paramref name="contentHash"/>.
    /// </summary>
    public async ValueTask<PluginVersionRecord?> FindVersionAsync(
        string packageId,
        string version,
        string? contentHash = null,
        CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(packageId);
        ArgumentException.ThrowIfNullOrWhiteSpace(version);

        await _gate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            foreach (var entry in _versions.Values)
            {
                var key = entry.Record.VersionKey;
                if (string.Equals(key.PackageId, packageId, StringComparison.Ordinal) &&
                    string.Equals(key.Version, version, StringComparison.Ordinal) &&
                    (string.IsNullOrWhiteSpace(contentHash) ||
                     string.Equals(key.ContentHash, contentHash, StringComparison.OrdinalIgnoreCase)))
                {
                    return entry.Record;
                }
            }

            return null;
        }
        finally
        {
            _gate.Release();
        }
    }

    /// <summary>
    /// Disposes synchronization resources.
    /// </summary>
    public void Dispose() => _gate.Dispose();

    private PluginVersionEntry GetRequiredVersionLocked(PackageVersionKey versionKey)
    {
        if (!_versions.TryGetValue(versionKey, out var entry))
        {
            throw new KeyNotFoundException($"Plugin package version '{versionKey}' is not registered.");
        }

        return entry;
    }

    private void RemoveDefaultRoutesForVersionLocked(PackageVersionKey versionKey)
    {
        var keysToRemove = new List<SpiderId>();
        foreach (var (spiderId, route) in _defaultRoutes)
        {
            if (route.VersionKey == versionKey)
            {
                keysToRemove.Add(spiderId);
            }
        }

        if (keysToRemove.Count > 0)
        {
            _routeRevision++;
            for (var i = 0; i < keysToRemove.Count; i++)
            {
                _defaultRoutes.Remove(keysToRemove[i]);
            }
        }
    }

    private void FreezeActivePinsForVersionLocked(PackageVersionKey versionKey, DateTimeOffset now)
    {
        var toFreeze = new List<RunId>();
        foreach (var (runId, pin) in _runPins)
        {
            if (pin.VersionKey == versionKey && pin.Status == PluginPinStatus.Active)
            {
                toFreeze.Add(runId);
            }
        }

        for (var i = 0; i < toFreeze.Count; i++)
        {
            var id = toFreeze[i];
            _runPins[id] = _runPins[id] with { Status = PluginPinStatus.Frozen, UpdatedAtUtc = now };
        }
    }

    private List<RunId> GetActiveRunIdsForVersionLocked(PackageVersionKey versionKey)
    {
        var result = new List<RunId>();
        foreach (var pin in _runPins.Values)
        {
            if (pin.VersionKey == versionKey && pin.Status == PluginPinStatus.Active)
            {
                result.Add(pin.RunId);
            }
        }

        return result;
    }

    private List<RunId> GetAllPinnedRunIdsForVersionLocked(PackageVersionKey versionKey)
    {
        var result = new List<RunId>();
        foreach (var pin in _runPins.Values)
        {
            if (pin.VersionKey == versionKey)
            {
                result.Add(pin.RunId);
            }
        }

        return result;
    }

    private InMemoryCheckpoint CaptureInMemoryStateLocked() => new(
        _routeRevision,
        new Dictionary<PackageVersionKey, PluginVersionEntry>(_versions),
        new Dictionary<SpiderId, PluginRouteEntry>(_defaultRoutes),
        new Dictionary<RunId, RunPackagePin>(_runPins));

    private void RestoreInMemoryStateLocked(InMemoryCheckpoint checkpoint)
    {
        _routeRevision = checkpoint.RouteRevision;
        _versions.Clear();
        foreach (var kv in checkpoint.Versions)
        {
            _versions[kv.Key] = kv.Value;
        }

        _defaultRoutes.Clear();
        foreach (var kv in checkpoint.Routes)
        {
            _defaultRoutes[kv.Key] = kv.Value;
        }

        _runPins.Clear();
        foreach (var kv in checkpoint.RunPins)
        {
            _runPins[kv.Key] = kv.Value;
        }
    }

    private async ValueTask PersistOrRollbackLockedAsync(InMemoryCheckpoint checkpoint, CancellationToken ct)
    {
        if (_stateStore is null)
        {
            return;
        }

        var snapshot = new PluginRegistrySnapshot(
            _routeRevision,
            _versions.Values.Select(static e => e.Record).ToArray(),
            _defaultRoutes.Values.ToArray(),
            _runPins.Values.ToArray());

        try
        {
            await _stateStore.SaveAsync(snapshot, ct).ConfigureAwait(false);
        }
        catch
        {
            RestoreInMemoryStateLocked(checkpoint);
            throw;
        }
    }

    private sealed record PluginVersionEntry(
        PluginVersionRecord Record,
        IReadOnlyList<SpiderDefinition> Definitions);

    private sealed record InMemoryCheckpoint(
        long RouteRevision,
        Dictionary<PackageVersionKey, PluginVersionEntry> Versions,
        Dictionary<SpiderId, PluginRouteEntry> Routes,
        Dictionary<RunId, RunPackagePin> RunPins);
}
