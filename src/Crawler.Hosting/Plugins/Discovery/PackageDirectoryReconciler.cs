using Crawler.Abstractions.Identifiers;
using Crawler.Abstractions.StateMachines;
using Crawler.Hosting.Plugins.Lifecycle;
using Crawler.Hosting.Plugins.Packaging;

namespace Crawler.Hosting.Plugins.Discovery;

/// <summary>
/// Policy options controlling idempotent package drop-directory reconciliation (Design 05 §3).
/// </summary>
public sealed class PackageReconciliationOptions
{
    /// <summary>
    /// Gets or sets whether newly discovered formal packages should be automatically loaded and activated.
    /// Defaults to <see langword="false"/> so formal activation remains an explicit controlled operation (Design 05 §3).
    /// </summary>
    public bool AutoActivate { get; set; }
}

/// <summary>
/// Per-entry outcome produced during a drop-directory reconciliation pass.
/// </summary>
public sealed record PackageReconciliationItem(
    string SourcePath,
    bool Succeeded,
    PackageVersionKey? VersionKey,
    PluginVersionState? ResultingState,
    string? ErrorMessage = null,
    bool Skipped = false,
    string? SkipReason = null);

/// <summary>
/// Summary report produced by a single idempotent <see cref="PackageDirectoryReconciler.ReconcileAsync"/> scan.
/// </summary>
public sealed record PackageReconciliationReport(
    IReadOnlyList<PackageReconciliationItem> Items,
    int InstalledCount,
    int ActivatedCount,
    int SkippedCount,
    int FailedCount);

/// <summary>
/// Performs full-scan idempotent reconciliation of a package drop directory (Design 05 §3).
/// Ignores half-written temporary files (<c>.tmp</c>/<c>.part</c>/<c>.partial</c>/<c>.crdownload</c>) and loose <c>.dll</c>
/// binaries without <c>spider.json</c>, stages newly discovered packages into <see cref="PluginVersionState.Validated"/>,
/// optionally activates ONLY newly registered <see cref="PluginVersionState.Validated"/> versions (never flapping already
/// drained, frozen, unloaded, or failed versions), and preserves previously active versions upon any failure (OC-08).
/// </summary>
public sealed class PackageDirectoryReconciler
{
    private readonly PluginLifecycleManager _lifecycleManager;
    private readonly PackageReconciliationOptions _options;

    /// <summary>
    /// Initializes a <see cref="PackageDirectoryReconciler"/>.
    /// </summary>
    public PackageDirectoryReconciler(
        PluginLifecycleManager lifecycleManager,
        PackageReconciliationOptions? options = null)
    {
        ArgumentNullException.ThrowIfNull(lifecycleManager);
        _lifecycleManager = lifecycleManager;
        _options = options ?? new PackageReconciliationOptions();
    }

    /// <summary>
    /// Scans <paramref name="dropDirectory"/> idempotently and reconciles all valid formal Spider Packages.
    /// </summary>
    public async ValueTask<PackageReconciliationReport> ReconcileAsync(
        string dropDirectory,
        CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(dropDirectory);

        var fullDropDir = Path.GetFullPath(dropDirectory);
        if (!Directory.Exists(fullDropDir))
        {
            return new PackageReconciliationReport(Array.Empty<PackageReconciliationItem>(), 0, 0, 0, 0);
        }

        var entries = Directory.EnumerateFileSystemEntries(fullDropDir)
            .OrderBy(static p => p, StringComparer.Ordinal)
            .ToList();

        var items = new List<PackageReconciliationItem>(entries.Count);
        var installedCount = 0;
        var activatedCount = 0;
        var skippedCount = 0;
        var failedCount = 0;

        foreach (var entryPath in entries)
        {
            ct.ThrowIfCancellationRequested();

            var name = Path.GetFileName(entryPath);
            if (SpiderManifestValidator.IsTemporaryFileName(name))
            {
                items.Add(new PackageReconciliationItem(
                    entryPath,
                    Succeeded: true,
                    VersionKey: null,
                    ResultingState: null,
                    Skipped: true,
                    SkipReason: "Ignored hidden or half-written temporary entry."));
                skippedCount++;
                continue;
            }

            if (File.Exists(entryPath))
            {
                if (name.EndsWith(".dll", StringComparison.OrdinalIgnoreCase))
                {
                    items.Add(new PackageReconciliationItem(
                        entryPath,
                        Succeeded: false,
                        VersionKey: null,
                        ResultingState: PluginVersionState.ValidationFailed,
                        ErrorMessage: "Rejected loose .dll file without spider.json package manifest (Design 05 §3).",
                        Skipped: true,
                        SkipReason: "Loose .dll files are never scanned or executed."));
                    skippedCount++;
                    continue;
                }

                if (!name.EndsWith(".spider", StringComparison.OrdinalIgnoreCase) &&
                    !name.EndsWith(".zip", StringComparison.OrdinalIgnoreCase))
                {
                    items.Add(new PackageReconciliationItem(
                        entryPath,
                        Succeeded: true,
                        VersionKey: null,
                        ResultingState: null,
                        Skipped: true,
                        SkipReason: "Ignored non-package file."));
                    skippedCount++;
                    continue;
                }
            }
            else if (Directory.Exists(entryPath))
            {
                var manifestFile = Path.Combine(entryPath, SpiderManifestValidator.ManifestFileName);
                if (!File.Exists(manifestFile))
                {
                    items.Add(new PackageReconciliationItem(
                        entryPath,
                        Succeeded: false,
                        VersionKey: null,
                        ResultingState: PluginVersionState.ValidationFailed,
                        ErrorMessage: "Directory does not contain required spider.json manifest.",
                        Skipped: true,
                        SkipReason: "Missing spider.json manifest."));
                    skippedCount++;
                    continue;
                }
            }

            var item = await ReconcileSingleEntryAsync(entryPath, ct).ConfigureAwait(false);
            items.Add(item);

            if (item.Skipped)
            {
                skippedCount++;
            }
            else if (item.Succeeded)
            {
                installedCount++;
                if (item.ResultingState == PluginVersionState.Active)
                {
                    activatedCount++;
                }
            }
            else
            {
                failedCount++;
            }
        }

        return new PackageReconciliationReport(items, installedCount, activatedCount, skippedCount, failedCount);
    }

    private async ValueTask<PackageReconciliationItem> ReconcileSingleEntryAsync(
        string entryPath,
        CancellationToken ct)
    {
        try
        {
            var (record, wasNewlyRegistered) = await _lifecycleManager.RegisterVersionDetailedAsync(entryPath, ct)
                .ConfigureAwait(false);

            // Idempotent no-op for already-registered versions: never re-activate Draining/Frozen/Unloaded/LoadFailed/UnloadFailed (OC-08).
            if (!wasNewlyRegistered)
            {
                return new PackageReconciliationItem(
                    entryPath,
                    Succeeded: true,
                    VersionKey: record.VersionKey,
                    ResultingState: record.State,
                    Skipped: true,
                    SkipReason: $"Version '{record.VersionKey}' is already registered in state '{record.State}'.");
            }

            var resultingState = record.State;
            if (_options.AutoActivate && resultingState == PluginVersionState.Validated)
            {
                var loadResult = await _lifecycleManager.LoadVersionAsync(record.VersionKey, ct).ConfigureAwait(false);
                if (!loadResult.Succeeded)
                {
                    return new PackageReconciliationItem(
                        entryPath,
                        Succeeded: false,
                        VersionKey: record.VersionKey,
                        ResultingState: loadResult.Record.State,
                        ErrorMessage: loadResult.ErrorMessage);
                }

                var activated = await _lifecycleManager.ActivateVersionAsync(record.VersionKey, exclusiveSwitch: false, ct).ConfigureAwait(false);
                resultingState = activated.State;
            }

            return new PackageReconciliationItem(
                entryPath,
                Succeeded: true,
                VersionKey: record.VersionKey,
                ResultingState: resultingState);
        }
        catch (Exception ex) when (ex is IOException or InvalidDataException or InvalidOperationException or UnauthorizedAccessException or InvalidStateTransitionException)
        {
            // Fault isolation: any failure installing, validating, loading, or activating a dropped package
            // preserves all previously active versions intact (Design 05 §3).
            return new PackageReconciliationItem(
                entryPath,
                Succeeded: false,
                VersionKey: null,
                ResultingState: PluginVersionState.ValidationFailed,
                ErrorMessage: ex.Message);
        }
    }
}
