using System.Buffers;
using System.Buffers.Binary;
using System.IO.Compression;
using System.Reflection.PortableExecutable;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using Crawler.Abstractions.Identifiers;
using Crawler.Abstractions.Ports;

namespace Crawler.Hosting.Plugins.Packaging;

/// <summary>
/// Metadata returned after deterministically packing a Spider build output directory into a <c>.spider</c> ZIP archive (Design 05 §1–§3).
/// </summary>
public sealed record PackagedSpiderArtifact(
    string ArchivePath,
    SpiderPackageManifest Manifest,
    PackageVersionKey VersionKey,
    int FileCount,
    long TotalBytes);

/// <summary>
/// Validates a compiled Spider Package output directory and packs it into a deterministic <c>.spider</c> ZIP archive (Design 05 §1–§3).
/// Computes the canonical SHA-256 hash over the exact bytes streamed into the archive in a single pass (eliminating TOCTOU drift).
/// </summary>
public sealed class SpiderPackagePacker
{
    private const int StreamBufferSize = 64 * 1024;
    private static readonly DateTimeOffset DeterministicEntryTimestamp = new(2026, 1, 1, 0, 0, 0, TimeSpan.Zero);
    private readonly PluginPackagingOptions _options;

    /// <summary>
    /// Initializes a <see cref="SpiderPackagePacker"/> with the specified packaging options.
    /// </summary>
    public SpiderPackagePacker(PluginPackagingOptions? options = null)
    {
        _options = options ?? new PluginPackagingOptions();
        _options.Validate();
    }

    /// <summary>
    /// Validates <paramref name="buildOutputDirectory"/> and writes a deterministic <c>.spider</c> archive to <paramref name="outputPath"/>.
    /// If <paramref name="outputPath"/> is a directory (or does not end with <c>.spider</c>/<c>.zip</c>), the archive file name
    /// <c>{packageId}-{version}.spider</c> is created inside that directory.
    /// </summary>
    public async ValueTask<PackagedSpiderArtifact> PackDirectoryAsync(
        string buildOutputDirectory,
        string outputPath,
        CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(buildOutputDirectory);
        ArgumentException.ThrowIfNullOrWhiteSpace(outputPath);

        var sourceDir = Path.GetFullPath(buildOutputDirectory);
        if (!Directory.Exists(sourceDir))
        {
            throw new DirectoryNotFoundException($"Build output directory '{sourceDir}' does not exist.");
        }

        var manifestPath = Path.Combine(sourceDir, SpiderManifestValidator.ManifestFileName);
        var manifestResult = SpiderManifestValidator.ParseAndValidateFile(manifestPath, _options.CurrentSdkVersion);
        if (!manifestResult.IsValid || manifestResult.Manifest is null)
        {
            throw new InvalidDataException(
                $"Spider manifest validation failed: {string.Join("; ", manifestResult.Errors)}");
        }

        var manifest = manifestResult.Manifest;
        ValidateRequiredPackageFiles(sourceDir, manifest);

        var files = SpiderPackageHasher.CollectCanonicalFiles(sourceDir);
        if (files.Count == 0)
        {
            throw new InvalidDataException($"Build output directory '{sourceDir}' contains no files.");
        }

        if (files.Count > _options.MaxArchiveEntries)
        {
            throw new InvalidDataException(
                $"Package contains {files.Count} files, exceeding MaxArchiveEntries ({_options.MaxArchiveEntries}).");
        }

        foreach (var (relativePath, _) in files)
        {
            if (SpiderManifestValidator.IsForbiddenRuntimeDumpFile(relativePath))
            {
                throw new InvalidDataException(
                    $"Package contains forbidden host runtime binary '{relativePath}' (Design 05 §2: do not bundle the full .NET runtime).");
            }
        }

        var archivePath = ResolveArchiveOutputPath(outputPath, manifest);
        var archiveDir = Path.GetDirectoryName(archivePath)!;
        Directory.CreateDirectory(archiveDir);

        var tempArchivePath = Path.Combine(archiveDir, $".pack-{Guid.NewGuid():N}.tmp");
        long totalBytes = 0;
        string contentHash;

        var lengthPrefix4 = new byte[4];
        var lengthPrefix8 = new byte[8];
        var buffer = ArrayPool<byte>.Shared.Rent(StreamBufferSize);
        try
        {
            using var hasher = IncrementalHash.CreateHash(HashAlgorithmName.SHA256);
            hasher.AppendData(SpiderPackageHasher.FormatHeaderUtf8);

            await using (var archiveStream = new FileStream(
                tempArchivePath,
                FileMode.CreateNew,
                FileAccess.Write,
                FileShare.None,
                StreamBufferSize,
                useAsync: true))
            using (var zip = new ZipArchive(archiveStream, ZipArchiveMode.Create, leaveOpen: false))
            {
                foreach (var (relativePath, fullPath) in files)
                {
                    ct.ThrowIfCancellationRequested();

                    var pathBytes = Encoding.UTF8.GetBytes(relativePath);
                    BinaryPrimitives.WriteInt32LittleEndian(lengthPrefix4, pathBytes.Length);
                    hasher.AppendData(lengthPrefix4);
                    hasher.AppendData(pathBytes);

                    var entry = zip.CreateEntry(relativePath, CompressionLevel.Optimal);
                    entry.LastWriteTime = DeterministicEntryTimestamp;

                    await using var entryStream = entry.Open();
                    await using var sourceStream = new FileStream(
                        fullPath,
                        FileMode.Open,
                        FileAccess.Read,
                        FileShare.Read,
                        StreamBufferSize,
                        useAsync: true);

                    var expectedLength = sourceStream.Length;
                    if (expectedLength > _options.MaxSingleEntryBytes)
                    {
                        throw new InvalidDataException(
                            $"Package file '{relativePath}' ({expectedLength} bytes) exceeds MaxSingleEntryBytes ({_options.MaxSingleEntryBytes}).");
                    }

                    BinaryPrimitives.WriteInt64LittleEndian(lengthPrefix8, expectedLength);
                    hasher.AppendData(lengthPrefix8);

                    long entryBytes = 0;
                    int read;
                    while ((read = await sourceStream.ReadAsync(buffer.AsMemory(0, StreamBufferSize), ct).ConfigureAwait(false)) > 0)
                    {
                        entryBytes += read;
                        if (entryBytes > _options.MaxSingleEntryBytes)
                        {
                            throw new InvalidDataException(
                                $"Package file '{relativePath}' exceeded MaxSingleEntryBytes ({_options.MaxSingleEntryBytes}) during streaming.");
                        }

                        totalBytes += read;
                        if (totalBytes > _options.MaxUncompressedArchiveBytes)
                        {
                            throw new InvalidDataException(
                                $"Package total uncompressed size ({totalBytes} bytes) exceeds MaxUncompressedArchiveBytes ({_options.MaxUncompressedArchiveBytes}).");
                        }

                        hasher.AppendData(buffer, 0, read);
                        await entryStream.WriteAsync(buffer.AsMemory(0, read), ct).ConfigureAwait(false);
                    }

                    if (entryBytes != expectedLength)
                    {
                        throw new IOException(
                            $"Package file '{relativePath}' changed length while packing (expected {expectedLength} bytes, streamed {entryBytes}).");
                    }
                }
            }

            contentHash = Convert.ToHexStringLower(hasher.GetHashAndReset());
            File.Move(tempArchivePath, archivePath, overwrite: true);
        }
        catch
        {
            TryDeleteFile(tempArchivePath);
            throw;
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(buffer);
        }

        var versionKey = new PackageVersionKey(manifest.PackageId, manifest.Version, contentHash);
        return new PackagedSpiderArtifact(archivePath, manifest, versionKey, files.Count, totalBytes);
    }

    internal static void ValidateRequiredPackageFiles(string packageRoot, SpiderPackageManifest manifest)
    {
        var entryAssemblyPath = Path.Combine(packageRoot, manifest.EntryAssembly.Replace('/', Path.DirectorySeparatorChar));
        if (!SpiderManifestValidator.IsPathStrictlyContainedIn(packageRoot, entryAssemblyPath) || !File.Exists(entryAssemblyPath))
        {
            throw new InvalidDataException(
                $"Declared entryAssembly '{manifest.EntryAssembly}' is missing from package directory.");
        }

        VerifyValidManagedPeAssembly(entryAssemblyPath, manifest.EntryAssembly);

        if (!string.IsNullOrWhiteSpace(manifest.ConfigurationSchema))
        {
            var schemaPath = Path.Combine(packageRoot, manifest.ConfigurationSchema.Replace('/', Path.DirectorySeparatorChar));
            if (!SpiderManifestValidator.IsPathStrictlyContainedIn(packageRoot, schemaPath) || !File.Exists(schemaPath))
            {
                throw new InvalidDataException(
                    $"Declared configurationSchema '{manifest.ConfigurationSchema}' is missing from package directory.");
            }

            var schemaBytes = SpiderManifestValidator.ReadBoundedFileBytes(
                schemaPath,
                SpiderManifestValidator.MaxMetadataFileBytes,
                manifest.ConfigurationSchema);
            using var doc = JsonDocument.Parse(schemaBytes);
            _ = doc.RootElement.ValueKind;
        }
    }

    internal static void VerifyValidManagedPeAssembly(string dllPath, string logicalName)
    {
        try
        {
            using var fs = new FileStream(dllPath, FileMode.Open, FileAccess.Read, FileShare.Read);
            using var peReader = new PEReader(fs);
            if (!peReader.HasMetadata)
            {
                throw new InvalidDataException(
                    $"Declared entryAssembly '{logicalName}' does not contain valid managed CLR metadata.");
            }
        }
        catch (BadImageFormatException ex)
        {
            throw new InvalidDataException(
                $"Declared entryAssembly '{logicalName}' is not a valid managed PE/DLL image: {ex.Message}",
                ex);
        }
    }

    private static string ResolveArchiveOutputPath(string outputPath, SpiderPackageManifest manifest)
    {
        var fullOutput = Path.GetFullPath(outputPath);
        if (fullOutput.EndsWith(".spider", StringComparison.OrdinalIgnoreCase) ||
            fullOutput.EndsWith(".zip", StringComparison.OrdinalIgnoreCase))
        {
            return fullOutput;
        }

        var safeFileName = $"{manifest.PackageId}-{manifest.Version}.spider";
        return Path.Combine(fullOutput, safeFileName);
    }

    private static void TryDeleteFile(string path)
    {
        try
        {
            if (File.Exists(path))
            {
                File.Delete(path);
            }
        }
        catch (IOException)
        {
            // Best-effort cleanup of temp file.
        }
        catch (UnauthorizedAccessException)
        {
            // Best-effort cleanup of temp file.
        }
    }
}
