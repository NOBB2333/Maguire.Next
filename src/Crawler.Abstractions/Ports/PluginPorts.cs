using Crawler.Abstractions.Identifiers;
using Crawler.Abstractions.StateMachines;

namespace Crawler.Abstractions.Ports;

/// <summary>
/// Authoritative state record for a deployed Spider Package version (Design 06 §2).
/// </summary>
public sealed record PluginVersionRecord(
    PackageVersionKey VersionKey,
    PluginVersionState State,
    SpiderPackageManifest Manifest,
    string ArtifactPath,
    DateTimeOffset DiscoveredAtUtc,
    DateTimeOffset UpdatedAtUtc,
    string? FailureReason = null);

/// <summary>
/// Outcome of loading and self-checking a validated Spider Package version.
/// </summary>
public sealed record PluginLoadResult(
    bool Succeeded,
    PluginVersionRecord Record,
    IReadOnlyList<SpiderDefinition> Spiders,
    string? ErrorMessage = null);

/// <summary>
/// Outcome of cooperatively unloading a Spider Package version (Design 06 §2).
/// </summary>
public sealed record PluginUnloadResult(
    bool Succeeded,
    PackageVersionKey VersionKey,
    PluginVersionState ResultingState,
    string? ErrorMessage = null);

/// <summary>
/// Port abstracting Spider Package validation, isolated loading, and cooperative unloading (implemented in <c>Crawler.Hosting/Plugins</c>).
/// </summary>
public interface IPluginLoader
{
    /// <summary>Validates package manifest, content hash, dependency structure, and SDK compatibility.</summary>
    ValueTask<PluginVersionRecord> ValidateAsync(string artifactPath, CancellationToken ct = default);

    /// <summary>Loads a validated package version into an isolated load context and registers its Spider definitions.</summary>
    ValueTask<PluginLoadResult> LoadAsync(PluginVersionRecord validatedRecord, CancellationToken ct = default);

    /// <summary>Initiates cooperative unload and verifies whether the load context became collectible.</summary>
    ValueTask<PluginUnloadResult> UnloadAsync(PackageVersionKey versionKey, CancellationToken ct = default);
}

/// <summary>
/// Port managing authoritative plugin version states, routing activation, draining, freezing, and unloading (Design 06 §1–§2).
/// </summary>
public interface IPluginRegistry
{
    /// <summary>Gets a specific package version record, or <see langword="null"/> if not found.</summary>
    ValueTask<PluginVersionRecord?> GetVersionAsync(PackageVersionKey versionKey, CancellationToken ct = default);

    /// <summary>Lists all known versions for a package identifier (or all packages when <paramref name="packageId"/> is null).</summary>
    ValueTask<IReadOnlyList<PluginVersionRecord>> ListVersionsAsync(string? packageId = null, CancellationToken ct = default);

    /// <summary>Gets the currently active default version for a Spider ID, if any.</summary>
    ValueTask<PluginVersionRecord?> GetActiveVersionAsync(SpiderId spiderId, CancellationToken ct = default);

    /// <summary>Activates a loaded package version as the default route for new runs/invocations.</summary>
    ValueTask<PluginVersionRecord> ActivateAsync(PackageVersionKey versionKey, CancellationToken ct = default);

    /// <summary>Transitions an active package version to draining while allowing in-flight runs to finish derived work.</summary>
    ValueTask<PluginVersionRecord> DrainAsync(PackageVersionKey versionKey, CancellationToken ct = default);

    /// <summary>Freezes claims on a package version while preserving pending tasks and artifact on disk.</summary>
    ValueTask<PluginVersionRecord> FreezeAsync(PackageVersionKey versionKey, CancellationToken ct = default);

    /// <summary>Unloads a drained or frozen package version from memory without deleting artifacts still needed for recovery.</summary>
    ValueTask<PluginUnloadResult> UnloadAsync(PackageVersionKey versionKey, CancellationToken ct = default);
}
