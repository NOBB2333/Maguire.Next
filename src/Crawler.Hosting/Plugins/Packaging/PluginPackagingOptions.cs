namespace Crawler.Hosting.Plugins.Packaging;

/// <summary>
/// Configuration options controlling Spider Package validation, deterministic packing,
/// isolated staging, and immutable artifact storage (Design 05 §1–§2).
/// </summary>
public sealed class PluginPackagingOptions
{
    /// <summary>
    /// Default host SDK version used for manifest <c>sdkVersion</c> compatibility checks.
    /// </summary>
    public const string DefaultSdkVersion = "0.1.0";

    /// <summary>
    /// Gets or sets the root directory of the immutable package store.
    /// Formal packages are stored under <c>packages/</c> and development packages under <c>dev-packages/</c>.
    /// </summary>
    public string StoreRootPath { get; set; } = Path.Combine(Environment.CurrentDirectory, ".crawler-store");

    /// <summary>
    /// Gets or sets the staging directory used for atomic unpacking and pre-publish validation.
    /// When null or whitespace, defaults to <c>{StoreRootPath}/staging</c>.
    /// </summary>
    public string? StagingRootPath { get; set; }

    /// <summary>
    /// Gets or sets the current host SDK SemVer version validated against package manifests.
    /// </summary>
    public string CurrentSdkVersion { get; set; } = DefaultSdkVersion;

    /// <summary>
    /// Gets or sets the maximum number of file entries permitted inside a single Spider Package archive.
    /// </summary>
    public int MaxArchiveEntries { get; set; } = 2048;

    /// <summary>
    /// Gets or sets the maximum total uncompressed byte size permitted across all entries in an archive (default 256 MiB).
    /// </summary>
    public long MaxUncompressedArchiveBytes { get; set; } = 256L * 1024 * 1024;

    /// <summary>
    /// Gets or sets the maximum uncompressed byte size permitted for any single file entry (default 64 MiB).
    /// </summary>
    public long MaxSingleEntryBytes { get; set; } = 64L * 1024 * 1024;

    /// <summary>
    /// Gets or sets the maximum number of cooperative GC verification iterations performed during ALC unload.
    /// </summary>
    public int MaxUnloadVerificationAttempts { get; set; } = 10;

    /// <summary>
    /// Gets the resolved absolute path of the immutable store root.
    /// </summary>
    public string ResolvedStoreRootPath => Path.GetFullPath(StoreRootPath);

    /// <summary>
    /// Gets the resolved absolute path of the staging root directory.
    /// </summary>
    public string ResolvedStagingRootPath =>
        string.IsNullOrWhiteSpace(StagingRootPath)
            ? Path.Combine(ResolvedStoreRootPath, "staging")
            : Path.GetFullPath(StagingRootPath);

    /// <summary>
    /// Gets the resolved directory storing immutable formal Spider Packages.
    /// </summary>
    public string FormalPackagesDirectory => Path.Combine(ResolvedStoreRootPath, "packages");

    /// <summary>
    /// Gets the resolved directory storing isolated development Spider Packages (<c>dev.&lt;session&gt;.&lt;seq&gt;</c>).
    /// </summary>
    public string DevPackagesDirectory => Path.Combine(ResolvedStoreRootPath, "dev-packages");

    /// <summary>
    /// Gets the path to the file-backed plugin registry state file inside the store root.
    /// </summary>
    public string RegistryStateFilePath => Path.Combine(ResolvedStoreRootPath, "registry-state.json");

    /// <summary>
    /// Validates all packaging and storage option invariants.
    /// </summary>
    public void Validate()
    {
        if (string.IsNullOrWhiteSpace(StoreRootPath))
        {
            throw new ArgumentException("StoreRootPath must be a non-empty path.", nameof(StoreRootPath));
        }

        if (!SpiderManifestValidator.TryParseSemVer(CurrentSdkVersion, out _, out _, out _))
        {
            throw new ArgumentException(
                $"CurrentSdkVersion '{CurrentSdkVersion}' must be a valid semantic version (major.minor.patch).",
                nameof(CurrentSdkVersion));
        }

        if (MaxArchiveEntries <= 0)
        {
            throw new ArgumentOutOfRangeException(
                nameof(MaxArchiveEntries),
                MaxArchiveEntries,
                "MaxArchiveEntries must be greater than zero.");
        }

        if (MaxSingleEntryBytes <= 0)
        {
            throw new ArgumentOutOfRangeException(
                nameof(MaxSingleEntryBytes),
                MaxSingleEntryBytes,
                "MaxSingleEntryBytes must be greater than zero.");
        }

        if (MaxUncompressedArchiveBytes <= 0 || MaxUncompressedArchiveBytes < MaxSingleEntryBytes)
        {
            throw new ArgumentOutOfRangeException(
                nameof(MaxUncompressedArchiveBytes),
                MaxUncompressedArchiveBytes,
                "MaxUncompressedArchiveBytes must be positive and >= MaxSingleEntryBytes.");
        }

        if (MaxUnloadVerificationAttempts <= 0)
        {
            throw new ArgumentOutOfRangeException(
                nameof(MaxUnloadVerificationAttempts),
                MaxUnloadVerificationAttempts,
                "MaxUnloadVerificationAttempts must be greater than zero.");
        }
    }
}
