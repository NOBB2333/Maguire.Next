using System.Buffers;
using System.IO.Compression;
using Crawler.Abstractions.Identifiers;
using Crawler.Abstractions.Ports;

namespace Crawler.Hosting.Plugins.Packaging;

/// <summary>
/// Result of atomically staging, validating, hashing, and publishing a Spider Package into the immutable store (Design 05 §1).
/// </summary>
public sealed record InstalledSpiderPackage(
    PackageVersionKey VersionKey,
    SpiderPackageManifest Manifest,
    string InstalledDirectory,
    bool IsDevelopmentPackage,
    bool WasAlreadyInstalled,
    int FileCount,
    long TotalBytes);

/// <summary>
/// Unified atomic staging installer accepting either a directory package or a <c>.spider</c> ZIP archive (Design 05 §1–§3).
/// Enforces zip-slip prevention, Unix symlink rejection, directory-entry bomb protection, streaming decompressed zip-bomb limits,
/// managed PE/manifest verification, canonical SHA-256 hashing, cross-process publish locking, formal version hash immutability,
/// and development package isolation.
/// </summary>
public sealed class SpiderPackageStagingInstaller : IDisposable
{
    private const int ExtractBufferSize = 64 * 1024;
    private const int UnixFileModeMask = 0xF000;
    private const int UnixSymlinkMode = 0xA000;
    private static readonly TimeSpan PublishFileLockTimeout = TimeSpan.FromSeconds(15);

    private readonly PluginPackagingOptions _options;
    private readonly SemaphoreSlim _publishLock = new(1, 1);

    /// <summary>
    /// Initializes a <see cref="SpiderPackageStagingInstaller"/>.
    /// </summary>
    public SpiderPackageStagingInstaller(PluginPackagingOptions? options = null)
    {
        _options = options ?? new PluginPackagingOptions();
        _options.Validate();
    }

    /// <summary>
    /// Gets the active packaging options used by this installer.
    /// </summary>
    public PluginPackagingOptions Options => _options;

    /// <summary>
    /// Atomically stages, validates, hashes, and publishes a Spider Package from either a directory or a <c>.spider</c> ZIP archive.
    /// </summary>
    public async ValueTask<InstalledSpiderPackage> InstallAsync(string sourcePath, CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(sourcePath);

        var fullSource = Path.GetFullPath(sourcePath);
        var isDirectory = Directory.Exists(fullSource);
        var isFile = !isDirectory && File.Exists(fullSource);

        if (!isDirectory && !isFile)
        {
            throw new FileNotFoundException($"Spider package source '{fullSource}' does not exist.", fullSource);
        }

        if (isFile)
        {
            ValidateSourceFileName(fullSource);
        }

        Directory.CreateDirectory(_options.ResolvedStagingRootPath);
        Directory.CreateDirectory(_options.FormalPackagesDirectory);
        Directory.CreateDirectory(_options.DevPackagesDirectory);

        var stagingDir = Path.Combine(_options.ResolvedStagingRootPath, $"stage-{Guid.NewGuid():N}");
        Directory.CreateDirectory(stagingDir);

        var movedToStore = false;
        try
        {
            var (fileCount, totalBytes) = isDirectory
                ? await StageDirectoryAsync(fullSource, stagingDir, ct).ConfigureAwait(false)
                : await StageArchiveAsync(fullSource, stagingDir, ct).ConfigureAwait(false);

            var manifestPath = Path.Combine(stagingDir, SpiderManifestValidator.ManifestFileName);
            var manifestResult = SpiderManifestValidator.ParseAndValidateFile(manifestPath, _options.CurrentSdkVersion);
            if (!manifestResult.IsValid || manifestResult.Manifest is null)
            {
                throw new InvalidDataException(
                    $"Spider manifest validation failed: {string.Join("; ", manifestResult.Errors)}");
            }

            var manifest = manifestResult.Manifest;
            SpiderPackagePacker.ValidateRequiredPackageFiles(stagingDir, manifest);

            var contentHash = await SpiderPackageHasher.ComputeDirectoryHashAsync(stagingDir, ct).ConfigureAwait(false);
            var versionKey = new PackageVersionKey(manifest.PackageId, manifest.Version, contentHash);
            var isDev = SpiderManifestValidator.IsDevelopmentVersion(manifest.Version);

            var basePackagesDir = isDev ? _options.DevPackagesDirectory : _options.FormalPackagesDirectory;
            // Canonical lowercase directory segments guarantee identical collision behavior on Windows, macOS, and Linux.
            var canonicalPackageDir = Path.Combine(basePackagesDir, CanonicalizeStoreSegment(manifest.PackageId));
            var versionParentDir = Path.Combine(canonicalPackageDir, CanonicalizeStoreSegment(manifest.Version));
            var finalDir = Path.Combine(versionParentDir, contentHash);

            await _publishLock.WaitAsync(ct).ConfigureAwait(false);
            try
            {
                using var osLock = await AcquireCrossProcessFileLockAsync(
                    Path.Combine(basePackagesDir, ".publish.lock"),
                    PublishFileLockTimeout,
                    ct).ConfigureAwait(false);

                if (Directory.Exists(versionParentDir))
                {
                    if (Directory.Exists(finalDir))
                    {
                        var existingManifest = Path.Combine(finalDir, SpiderManifestValidator.ManifestFileName);
                        if (File.Exists(existingManifest))
                        {
                            var existingParsed = SpiderManifestValidator.ParseAndValidateFile(existingManifest, _options.CurrentSdkVersion);
                            if (existingParsed.IsValid && existingParsed.Manifest is not null &&
                                (!string.Equals(existingParsed.Manifest.PackageId, manifest.PackageId, StringComparison.Ordinal) ||
                                 !string.Equals(existingParsed.Manifest.Version, manifest.Version, StringComparison.Ordinal)))
                            {
                                throw new InvalidOperationException(
                                    $"Case-colliding package identity '{manifest.PackageId}@{manifest.Version}' conflicts with existing installed package '{existingParsed.Manifest.PackageId}@{existingParsed.Manifest.Version}'.");
                            }

                            return new InstalledSpiderPackage(
                                versionKey,
                                manifest,
                                finalDir,
                                isDev,
                                WasAlreadyInstalled: true,
                                fileCount,
                                totalBytes);
                        }
                    }

                    foreach (var existingHashDir in Directory.EnumerateDirectories(versionParentDir))
                    {
                        var existingName = Path.GetFileName(existingHashDir);
                        if (existingName.StartsWith(".tmp-", StringComparison.Ordinal))
                        {
                            continue;
                        }

                        if (!string.Equals(existingName, contentHash, StringComparison.Ordinal))
                        {
                            throw new InvalidOperationException(
                                $"Package '{manifest.PackageId}' version '{manifest.Version}' is already installed with a different content hash '{existingName}' (attempted '{contentHash}'). Official versions cannot be overwritten with different content (Design 05 §1).");
                        }
                    }
                }

                Directory.CreateDirectory(versionParentDir);
                PublishStagingDirectoryAtomically(stagingDir, versionParentDir, finalDir);
                movedToStore = true;

                return new InstalledSpiderPackage(
                    versionKey,
                    manifest,
                    finalDir,
                    isDev,
                    WasAlreadyInstalled: false,
                    fileCount,
                    totalBytes);
            }
            finally
            {
                _publishLock.Release();
            }
        }
        finally
        {
            if (!movedToStore)
            {
                TryDeleteDirectory(stagingDir);
            }
        }
    }

    /// <summary>
    /// Validates and stages a directory or <c>.spider</c> ZIP archive into <paramref name="destinationStagingDir"/>
    /// applying full ZipSlip, symlink, entry-count, forbidden-extension, and streaming zip-bomb limits (WP09-03).
    /// </summary>
    internal ValueTask<(int FileCount, long TotalBytes)> StageValidatedSourceAsync(
        string sourcePath,
        string destinationStagingDir,
        CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(sourcePath);
        ArgumentException.ThrowIfNullOrWhiteSpace(destinationStagingDir);

        var fullSource = Path.GetFullPath(sourcePath);
        if (Directory.Exists(fullSource))
        {
            return StageDirectoryAsync(fullSource, destinationStagingDir, ct);
        }

        if (File.Exists(fullSource))
        {
            ValidateSourceFileName(fullSource);
            return StageArchiveAsync(fullSource, destinationStagingDir, ct);
        }

        throw new FileNotFoundException($"Spider package source '{fullSource}' does not exist.", fullSource);
    }

    /// <summary>
    /// Disposes synchronization resources held by this installer.
    /// </summary>
    public void Dispose() => _publishLock.Dispose();

    internal static async ValueTask<FileStream> AcquireCrossProcessFileLockAsync(
        string lockFilePath,
        TimeSpan timeout,
        CancellationToken ct)
    {
        var dir = Path.GetDirectoryName(lockFilePath)!;
        Directory.CreateDirectory(dir);

        var deadline = DateTimeOffset.UtcNow.Add(timeout);
        while (true)
        {
            ct.ThrowIfCancellationRequested();
            try
            {
                return new FileStream(
                    lockFilePath,
                    FileMode.OpenOrCreate,
                    FileAccess.ReadWrite,
                    FileShare.None,
                    bufferSize: 1,
                    FileOptions.None);
            }
            catch (IOException) when (DateTimeOffset.UtcNow < deadline)
            {
                await Task.Delay(25, ct).ConfigureAwait(false);
            }
            catch (UnauthorizedAccessException) when (DateTimeOffset.UtcNow < deadline)
            {
                await Task.Delay(25, ct).ConfigureAwait(false);
            }
        }
    }

    private static void ValidateSourceFileName(string fullSource)
    {
        var fileName = Path.GetFileName(fullSource);
        if (SpiderManifestValidator.IsTemporaryFileName(fileName))
        {
            throw new InvalidDataException(
                $"Rejected incomplete/temporary package file '{fileName}'.");
        }

        if (fileName.EndsWith(".dll", StringComparison.OrdinalIgnoreCase))
        {
            throw new InvalidDataException(
                $"Rejected loose assembly '{fileName}'; Spider Packages must be installed as a validated directory or .spider archive with spider.json (Design 05 §3).");
        }
    }

    private async ValueTask<(int FileCount, long TotalBytes)> StageDirectoryAsync(
        string sourceDir,
        string stagingDir,
        CancellationToken ct)
    {
        if ((File.GetAttributes(sourceDir) & FileAttributes.ReparsePoint) != 0)
        {
            throw new InvalidDataException($"Rejected symbolic link / reparse point package directory '{Path.GetFileName(sourceDir)}'.");
        }

        var files = SpiderPackageHasher.CollectCanonicalFiles(sourceDir);
        if (files.Count == 0)
        {
            throw new InvalidDataException($"Package directory '{sourceDir}' is empty.");
        }

        if (files.Count > _options.MaxArchiveEntries)
        {
            throw new InvalidDataException(
                $"Package directory contains {files.Count} files, exceeding MaxArchiveEntries ({_options.MaxArchiveEntries}).");
        }

        long totalBytes = 0;
        var buffer = ArrayPool<byte>.Shared.Rent(ExtractBufferSize);
        try
        {
            foreach (var (relativePath, fullPath) in files)
            {
                ct.ThrowIfCancellationRequested();

                if (SpiderManifestValidator.IsForbiddenRuntimeDumpFile(relativePath))
                {
                    throw new InvalidDataException(
                        $"Package contains forbidden host runtime binary '{relativePath}' (Design 05 §2).");
                }

                var destinationPath = Path.Combine(stagingDir, relativePath.Replace('/', Path.DirectorySeparatorChar));
                if (!SpiderManifestValidator.IsPathStrictlyContainedIn(stagingDir, destinationPath))
                {
                    throw new InvalidDataException($"Package entry '{relativePath}' escapes staging root.");
                }

                Directory.CreateDirectory(Path.GetDirectoryName(destinationPath)!);

                await using var sourceStream = new FileStream(
                    fullPath,
                    FileMode.Open,
                    FileAccess.Read,
                    FileShare.Read,
                    ExtractBufferSize,
                    useAsync: true);
                await using var destStream = new FileStream(
                    destinationPath,
                    FileMode.CreateNew,
                    FileAccess.Write,
                    FileShare.None,
                    ExtractBufferSize,
                    useAsync: true);

                long entryBytes = 0;
                int read;
                while ((read = await sourceStream.ReadAsync(buffer.AsMemory(0, ExtractBufferSize), ct).ConfigureAwait(false)) > 0)
                {
                    entryBytes += read;
                    if (entryBytes > _options.MaxSingleEntryBytes)
                    {
                        throw new InvalidDataException(
                            $"Package file '{relativePath}' exceeds MaxSingleEntryBytes ({_options.MaxSingleEntryBytes}).");
                    }

                    totalBytes += read;
                    if (totalBytes > _options.MaxUncompressedArchiveBytes)
                    {
                        throw new InvalidDataException(
                            $"Package total uncompressed bytes exceeds MaxUncompressedArchiveBytes ({_options.MaxUncompressedArchiveBytes}).");
                    }

                    await destStream.WriteAsync(buffer.AsMemory(0, read), ct).ConfigureAwait(false);
                }
            }
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(buffer);
        }

        return (files.Count, totalBytes);
    }

    private async ValueTask<(int FileCount, long TotalBytes)> StageArchiveAsync(
        string archivePath,
        string stagingDir,
        CancellationToken ct)
    {
        if ((File.GetAttributes(archivePath) & FileAttributes.ReparsePoint) != 0)
        {
            throw new InvalidDataException($"Rejected symbolic link / reparse point archive '{Path.GetFileName(archivePath)}'.");
        }

        await using var fileStream = new FileStream(
            archivePath,
            FileMode.Open,
            FileAccess.Read,
            FileShare.Read,
            ExtractBufferSize,
            useAsync: true);

        ZipArchive archive;
        try
        {
            archive = new ZipArchive(fileStream, ZipArchiveMode.Read, leaveOpen: false);
        }
        catch (InvalidDataException ex)
        {
            throw new InvalidDataException($"Corrupted or invalid .spider archive '{Path.GetFileName(archivePath)}': {ex.Message}", ex);
        }

        using (archive)
        {
            // Enforce entry cap on TOTAL entries (including directory records) before iterating to prevent directory-entry bombs.
            if (archive.Entries.Count > _options.MaxArchiveEntries)
            {
                throw new InvalidDataException(
                    $"Archive contains {archive.Entries.Count} entries, exceeding MaxArchiveEntries ({_options.MaxArchiveEntries}).");
            }

            var seenEntries = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
            var fileCount = 0;
            long totalBytes = 0;
            var buffer = ArrayPool<byte>.Shared.Rent(ExtractBufferSize);
            try
            {
                foreach (var entry in archive.Entries)
                {
                    ct.ThrowIfCancellationRequested();

                    var unixFileType = (entry.ExternalAttributes >> 16) & UnixFileModeMask;
                    if (unixFileType == UnixSymlinkMode)
                    {
                        throw new InvalidDataException(
                            $"Archive entry '{entry.FullName}' is a Unix symbolic link, which is not permitted.");
                    }

                    var rawName = entry.FullName;

                    // Reject root "/" directory entries and validate subdirectory entries against traversal.
                    if (rawName.EndsWith('/') && string.IsNullOrEmpty(entry.Name))
                    {
                        var trimmedDir = rawName.TrimEnd('/');
                        if (trimmedDir.Length == 0)
                        {
                            throw new InvalidDataException("Archive contains illegal root directory entry '/'.");
                        }

                        if (!SpiderManifestValidator.TryValidateSafeRelativePath(trimmedDir, "archiveDirectory", out _, out var dirError))
                        {
                            throw new InvalidDataException($"Zip-slip or unsafe archive directory '{rawName}': {dirError}");
                        }

                        continue;
                    }

                    fileCount++;
                    if (fileCount > _options.MaxArchiveEntries)
                    {
                        throw new InvalidDataException(
                            $"Archive exceeds MaxArchiveEntries ({_options.MaxArchiveEntries}).");
                    }

                    if (!SpiderManifestValidator.TryValidateSafeRelativePath(rawName, "archiveEntry", out var normalized, out var entryError))
                    {
                        throw new InvalidDataException($"Zip-slip or unsafe archive entry '{rawName}': {entryError}");
                    }

                    if (!seenEntries.Add(normalized))
                    {
                        throw new InvalidDataException($"Archive contains duplicate or case-conflicting entry '{normalized}'.");
                    }

                    if (SpiderManifestValidator.IsForbiddenRuntimeDumpFile(normalized))
                    {
                        throw new InvalidDataException(
                            $"Archive contains forbidden host runtime binary '{normalized}' (Design 05 §2).");
                    }

                    var destinationPath = Path.Combine(stagingDir, normalized.Replace('/', Path.DirectorySeparatorChar));
                    if (!SpiderManifestValidator.IsPathStrictlyContainedIn(stagingDir, destinationPath))
                    {
                        throw new InvalidDataException($"Archive entry '{rawName}' resolves outside staging root.");
                    }

                    Directory.CreateDirectory(Path.GetDirectoryName(destinationPath)!);

                    await using var entryStream = entry.Open();
                    await using var destStream = new FileStream(
                        destinationPath,
                        FileMode.CreateNew,
                        FileAccess.Write,
                        FileShare.None,
                        ExtractBufferSize,
                        useAsync: true);

                    // Enforce decompressed size caps on ACTUAL bytes read (never trusting ZIP central directory metadata).
                    long entryBytes = 0;
                    int read;
                    while ((read = await entryStream.ReadAsync(buffer.AsMemory(0, ExtractBufferSize), ct).ConfigureAwait(false)) > 0)
                    {
                        entryBytes += read;
                        if (entryBytes > _options.MaxSingleEntryBytes)
                        {
                            throw new InvalidDataException(
                                $"Archive entry '{normalized}' exceeded MaxSingleEntryBytes ({_options.MaxSingleEntryBytes}) during decompression (zip-bomb protection).");
                        }

                        totalBytes += read;
                        if (totalBytes > _options.MaxUncompressedArchiveBytes)
                        {
                            throw new InvalidDataException(
                                $"Archive exceeded MaxUncompressedArchiveBytes ({_options.MaxUncompressedArchiveBytes}) during decompression (zip-bomb protection).");
                        }

                        await destStream.WriteAsync(buffer.AsMemory(0, read), ct).ConfigureAwait(false);
                    }
                }
            }
            finally
            {
                ArrayPool<byte>.Shared.Return(buffer);
            }

            if (fileCount == 0)
            {
                throw new InvalidDataException($"Archive '{Path.GetFileName(archivePath)}' contains no files.");
            }

            return (fileCount, totalBytes);
        }
    }

    private static void PublishStagingDirectoryAtomically(
        string stagingDir,
        string versionParentDir,
        string finalDir)
    {
        try
        {
            Directory.Move(stagingDir, finalDir);
            return;
        }
        catch (IOException) when (!Directory.Exists(finalDir))
        {
            // Cross-device / cross-mount move (e.g., Windows different drive or Linux/macOS EXDEV):
            // copy into a sibling temporary directory on the destination filesystem, then atomically rename.
        }

        var siblingTemp = Path.Combine(versionParentDir, $".tmp-{Guid.NewGuid():N}");
        try
        {
            CopyDirectoryRecursive(stagingDir, siblingTemp);
            Directory.Move(siblingTemp, finalDir);
        }
        catch
        {
            TryDeleteDirectory(siblingTemp);
            throw;
        }

        TryDeleteDirectory(stagingDir);
    }

    private static void CopyDirectoryRecursive(string sourceDir, string destinationDir)
    {
        Directory.CreateDirectory(destinationDir);
        foreach (var file in Directory.EnumerateFiles(sourceDir, "*", SearchOption.AllDirectories))
        {
            var rel = Path.GetRelativePath(sourceDir, file);
            var target = Path.Combine(destinationDir, rel);
            Directory.CreateDirectory(Path.GetDirectoryName(target)!);
            File.Copy(file, target, overwrite: false);
        }
    }

    private static string CanonicalizeStoreSegment(string raw) => raw.Trim().ToLowerInvariant();

    internal static void TryDeleteDirectory(string path)
    {
        try
        {
            if (Directory.Exists(path))
            {
                Directory.Delete(path, recursive: true);
            }
        }
        catch (IOException)
        {
            // Best-effort cleanup of temp directory.
        }
        catch (UnauthorizedAccessException)
        {
            // Best-effort cleanup of temp directory.
        }
    }
}
