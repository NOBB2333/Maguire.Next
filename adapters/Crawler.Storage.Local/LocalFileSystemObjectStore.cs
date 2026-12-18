using System.Buffers;
using System.Globalization;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using System.Text.RegularExpressions;
using Crawler.Abstractions.Assets;
using Crawler.Abstractions.Identifiers;
using Microsoft.Win32.SafeHandles;

namespace Crawler.Storage.Local;

/// <summary>
/// Durable local NVMe/filesystem implementation of <see cref="IObjectStore"/> enforcing strict root containment,
/// symlink/NTFS-junction reparse-point rejection, Windows reserved filename rejection, disk-full backpressure (R12),
/// atomic fsync-then-move publication with race-safe <c>ConditionalCreate</c>, true <see cref="RandomAccess"/> range reads,
/// and full staged multipart uploads (TECHNICAL-SPEC.md §12.5.2).
/// </summary>
public sealed class LocalFileSystemObjectStore : IObjectStore, IObjectStorePrefixLister
{
    private const int CopyBufferBytes = 64 * 1024;
    private const int WinErrorDiskFull = unchecked((int)0x80070070);
    private const int WinErrorHandleDiskFull = unchecked((int)0x80070027);
    private const int PosixEnospc = 28;
    private const int PosixEdquot = 122;

    private static readonly StringComparison PathComparison = OperatingSystem.IsWindows()
        ? StringComparison.OrdinalIgnoreCase
        : StringComparison.Ordinal;

    private static readonly Regex ValidUploadIdRegex = new(
        "^[A-Za-z0-9_-]{1,128}$",
        RegexOptions.Compiled | RegexOptions.CultureInvariant);

    private readonly LocalObjectStoreOptions _options;
    private readonly string _rootDirectory;
    private readonly string _rootWithSeparator;
    private readonly string _stagingDirectory;
    private readonly string _multipartDirectory;
    private readonly string _metadataDirectory;

    /// <summary>Initializes a validated <see cref="LocalFileSystemObjectStore"/>.</summary>
    public LocalFileSystemObjectStore(LocalObjectStoreOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);
        options.Validate();

        _options = options;
        _rootDirectory = Path.GetFullPath(options.RootDirectory).TrimEnd(Path.DirectorySeparatorChar, Path.AltDirectorySeparatorChar);
        if (Directory.Exists(_rootDirectory) && IsReparsePoint(_rootDirectory))
        {
            throw new ObjectStoreException(
                ObjectStoreErrorKind.PathViolation,
                "Configured RootDirectory must not be a symbolic link or NTFS junction reparse point.");
        }

        Directory.CreateDirectory(_rootDirectory);
        _rootWithSeparator = _rootDirectory + Path.DirectorySeparatorChar;
        _stagingDirectory = Path.Combine(_rootDirectory, ".staging");
        _multipartDirectory = Path.Combine(_rootDirectory, ".multipart");
        _metadataDirectory = Path.Combine(_rootDirectory, ".meta");

        Directory.CreateDirectory(_stagingDirectory);
        Directory.CreateDirectory(_multipartDirectory);
        Directory.CreateDirectory(_metadataDirectory);
    }

    /// <inheritdoc />
    public string StoreId => _options.StoreId;

    /// <inheritdoc />
    public ObjectStoreCapabilities Capabilities =>
        ObjectStoreCapabilities.ConditionalCreate |
        ObjectStoreCapabilities.Checksum |
        ObjectStoreCapabilities.RangeRead |
        ObjectStoreCapabilities.Multipart |
        ObjectStoreCapabilities.DurabilityClass;

    /// <inheritdoc />
    public StorageDurabilityClass DurabilityClass => _options.DurabilityClass;

    /// <summary>Gets the canonical full path to the configured root directory.</summary>
    public string RootDirectory => _rootDirectory;

    /// <inheritdoc />
    public async ValueTask<ObjectWriteReceipt> PutAsync(
        ObjectKey key,
        Stream content,
        ObjectWriteOptions? options = null,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(key);
        ArgumentNullException.ThrowIfNull(content);
        ct.ThrowIfCancellationRequested();

        var writeOpts = options ?? ObjectWriteOptions.Default;
        var effectiveMaxBytes = writeOpts.MaxBytes.HasValue
            ? Math.Min(writeOpts.MaxBytes.Value, _options.MaxObjectBytes)
            : _options.MaxObjectBytes;

        var finalPath = ResolveAndVerifyTargetPath(key);
        EnsureFreeDiskSpace();

        Directory.CreateDirectory(_stagingDirectory);
        var tempPath = Path.Combine(_stagingDirectory, $"{Guid.NewGuid():N}.tmp");
        var moved = false;

        try
        {
            var (sizeBytes, sha256Hex) = await StreamToTempFileAsync(
                content,
                tempPath,
                effectiveMaxBytes,
                writeOpts.ExpectedSha256,
                ct).ConfigureAwait(false);

            var parentDir = Path.GetDirectoryName(finalPath)!;
            EnsureDirectoryChainSafe(parentDir);

            // Re-verify target file itself is not a reparse point right before move.
            if (Path.Exists(finalPath) && IsReparsePoint(finalPath))
            {
                throw new ObjectStoreException(
                    ObjectStoreErrorKind.PathViolation,
                    $"Target object path for '{key.FullObjectPath}' is a forbidden reparse point.");
            }

            var etag = $"\"{sha256Hex}\"";
            var nowUtc = _options.TimeProvider.GetUtcNow();

            if (writeOpts.ConditionalCreate)
            {
                try
                {
                    File.Move(tempPath, finalPath, overwrite: false);
                    moved = true;
                }
                catch (IOException ex) when (!IsDiskFull(ex) && File.Exists(finalPath))
                {
                    // Atomic create-new lost race or object already existed: never overwrite!
                    TryDeleteFileQuietly(tempPath);
                    var existing = await ReadOrComputeExistingMetadataAsync(key, finalPath, ct).ConfigureAwait(false);
                    return new ObjectWriteReceipt(
                        StoreId,
                        key,
                        existing.SizeBytes,
                        existing.Sha256Hex ?? string.Empty,
                        existing.ETag,
                        existing.VersionId,
                        DurabilityClass,
                        CreatedNew: false);
                }
            }
            else
            {
                File.Move(tempPath, finalPath, overwrite: true);
                moved = true;
            }

            await WriteMetadataSidecarAsync(
                key,
                new LocalObjectMetadataRecord(
                    key.FullObjectPath,
                    sizeBytes,
                    sha256Hex,
                    etag,
                    writeOpts.ContentType,
                    nowUtc),
                ct).ConfigureAwait(false);

            return new ObjectWriteReceipt(
                StoreId,
                key,
                sizeBytes,
                sha256Hex,
                etag,
                VersionId: null,
                DurabilityClass,
                CreatedNew: true);
        }
        catch (IOException ex) when (IsDiskFull(ex))
        {
            throw new ObjectStoreException(
                ObjectStoreErrorKind.DiskFull,
                $"Local storage '{StoreId}' ran out of disk space while writing '{key.FullObjectPath}'.",
                innerException: ex);
        }
        finally
        {
            if (!moved)
            {
                TryDeleteFileQuietly(tempPath);
            }
        }
    }

    /// <inheritdoc />
    public ValueTask<Stream> GetRangeAsync(
        ObjectKey key,
        long offset = 0,
        long? length = null,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(key);
        ArgumentOutOfRangeException.ThrowIfNegative(offset);
        if (length.HasValue)
        {
            ArgumentOutOfRangeException.ThrowIfNegative(length.Value);
        }

        ct.ThrowIfCancellationRequested();
        var finalPath = ResolveAndVerifyTargetPath(key);
        EnsureExistingPathChainSafe(finalPath);

        if (!File.Exists(finalPath))
        {
            throw new ObjectStoreException(
                ObjectStoreErrorKind.NotFound,
                $"Object '{key.FullObjectPath}' was not found in local store '{StoreId}'.");
        }

        SafeFileHandle handle;
        try
        {
            handle = File.OpenHandle(
                finalPath,
                FileMode.Open,
                FileAccess.Read,
                FileShare.Read | FileShare.Delete,
                FileOptions.Asynchronous);
        }
        catch (FileNotFoundException ex)
        {
            throw new ObjectStoreException(
                ObjectStoreErrorKind.NotFound,
                $"Object '{key.FullObjectPath}' was not found in local store '{StoreId}'.",
                innerException: ex);
        }

        try
        {
            var fileLength = RandomAccess.GetLength(handle);
            if (offset > fileLength)
            {
                handle.Dispose();
                throw new ArgumentOutOfRangeException(
                    nameof(offset),
                    offset,
                    $"Range offset {offset} exceeds object length {fileLength}.");
            }

            var remaining = fileLength - offset;
            var effectiveLength = length.HasValue ? Math.Min(length.Value, remaining) : remaining;
            Stream rangeStream = new BoundedRandomAccessReadStream(handle, offset, effectiveLength);
            return ValueTask.FromResult(rangeStream);
        }
        catch
        {
            handle.Dispose();
            throw;
        }
    }

    /// <inheritdoc />
    public async ValueTask<ObjectMetadata?> HeadAsync(ObjectKey key, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(key);
        ct.ThrowIfCancellationRequested();

        var finalPath = ResolveAndVerifyTargetPath(key);
        EnsureExistingPathChainSafe(finalPath);

        if (!File.Exists(finalPath))
        {
            return null;
        }

        var sidecar = await TryReadMetadataSidecarAsync(key, ct).ConfigureAwait(false);
        var info = new FileInfo(finalPath);
        if (!info.Exists)
        {
            return null;
        }

        // WP05-14: Discard stale/corrupt sidecar metadata whenever recorded SizeBytes disagrees with on-disk file length.
        if (sidecar is not null && sidecar.SizeBytes != info.Length)
        {
            sidecar = null;
        }

        var lastMod = sidecar?.LastModifiedUtc ?? new DateTimeOffset(info.LastWriteTimeUtc, TimeSpan.Zero);
        return new ObjectMetadata(
            StoreId,
            key,
            info.Length,
            sidecar?.Sha256Hex,
            sidecar?.ETag,
            VersionId: null,
            sidecar?.ContentType ?? "application/octet-stream",
            DurabilityClass,
            lastMod);
    }

    /// <inheritdoc />
    public ValueTask<bool> DeleteAsync(ObjectKey key, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(key);
        ct.ThrowIfCancellationRequested();

        var finalPath = ResolveAndVerifyTargetPath(key);
        EnsureExistingPathChainSafe(finalPath);

        var existed = false;
        if (File.Exists(finalPath))
        {
            try
            {
                File.Delete(finalPath);
                existed = true;
            }
            catch (FileNotFoundException)
            {
                existed = false;
            }
        }

        TryDeleteFileQuietly(GetMetadataSidecarPath(key));
        return ValueTask.FromResult(existed);
    }

    /// <inheritdoc />
    public async ValueTask<MultipartUploadSession> BeginMultipartAsync(
        ObjectKey key,
        string? contentType = null,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(key);
        ct.ThrowIfCancellationRequested();
        _ = ResolveAndVerifyTargetPath(key);
        EnsureFreeDiskSpace();

        var uploadId = Guid.NewGuid().ToString("N");
        var uploadDir = GetMultipartSessionDirectory(uploadId);
        Directory.CreateDirectory(uploadDir);

        var resolvedContentType = string.IsNullOrWhiteSpace(contentType) ? "application/octet-stream" : contentType.Trim();
        var startedAt = _options.TimeProvider.GetUtcNow();
        var manifest = new MultipartManifestRecord(
            uploadId,
            key.FullObjectPath,
            resolvedContentType,
            startedAt);

        var manifestPath = Path.Combine(uploadDir, "manifest.json");
        var manifestBytes = JsonSerializer.SerializeToUtf8Bytes(manifest);
        await WriteAtomicFileAsync(manifestPath, manifestBytes, ct).ConfigureAwait(false);

        return new MultipartUploadSession(StoreId, key, uploadId, resolvedContentType, startedAt);
    }

    /// <inheritdoc />
    public async ValueTask<UploadedPartInfo> UploadPartAsync(
        MultipartUploadSession session,
        int partNumber,
        Stream content,
        long? expectedLength = null,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(session);
        ArgumentNullException.ThrowIfNull(content);
        if (partNumber is < 1 or > 10_000)
        {
            throw new ArgumentOutOfRangeException(nameof(partNumber), partNumber, "Multipart partNumber must be between 1 and 10000.");
        }

        if (expectedLength.HasValue)
        {
            ArgumentOutOfRangeException.ThrowIfNegative(expectedLength.Value);
        }

        ct.ThrowIfCancellationRequested();
        EnsureFreeDiskSpace();

        var uploadDir = await ValidateActiveMultipartSessionAsync(session, ct).ConfigureAwait(false);
        var partTempPath = Path.Combine(uploadDir, string.Create(CultureInfo.InvariantCulture, $"part-{partNumber:D5}-{Guid.NewGuid():N}.tmp"));
        var partFinalPath = Path.Combine(uploadDir, string.Create(CultureInfo.InvariantCulture, $"part-{partNumber:D5}.bin"));
        var moved = false;

        try
        {
            var (sizeBytes, sha256Hex) = await StreamToTempFileAsync(
                content,
                partTempPath,
                expectedLength ?? _options.MaxObjectBytes,
                expectedSha256: null,
                ct).ConfigureAwait(false);

            if (expectedLength.HasValue && sizeBytes != expectedLength.Value)
            {
                throw new ObjectStoreException(
                    ObjectStoreErrorKind.SizeLimitExceeded,
                    string.Create(
                        CultureInfo.InvariantCulture,
                        $"Uploaded part {partNumber} length ({sizeBytes}) did not match expectedLength ({expectedLength.Value})."));
            }

            File.Move(partTempPath, partFinalPath, overwrite: true);
            moved = true;

            var etag = $"\"{sha256Hex}\"";
            var metaPath = Path.Combine(uploadDir, string.Create(CultureInfo.InvariantCulture, $"part-{partNumber:D5}.meta.json"));
            await WriteAtomicFileAsync(
                metaPath,
                JsonSerializer.SerializeToUtf8Bytes(new MultipartPartRecord(partNumber, etag, sizeBytes, sha256Hex)),
                ct).ConfigureAwait(false);

            return new UploadedPartInfo(partNumber, etag, sizeBytes, sha256Hex);
        }
        catch (IOException ex) when (IsDiskFull(ex))
        {
            throw new ObjectStoreException(
                ObjectStoreErrorKind.DiskFull,
                $"Local storage '{StoreId}' ran out of disk space during multipart part {partNumber}.",
                innerException: ex);
        }
        finally
        {
            if (!moved)
            {
                TryDeleteFileQuietly(partTempPath);
            }
        }
    }

    /// <inheritdoc />
    public async ValueTask<ObjectWriteReceipt> CompleteMultipartAsync(
        MultipartUploadSession session,
        IReadOnlyList<UploadedPartInfo> parts,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(session);
        ArgumentNullException.ThrowIfNull(parts);
        if (parts.Count == 0)
        {
            throw new ArgumentException("CompleteMultipartAsync requires at least one uploaded part.", nameof(parts));
        }

        ct.ThrowIfCancellationRequested();
        EnsureFreeDiskSpace();

        var uploadDir = await ValidateActiveMultipartSessionAsync(session, ct).ConfigureAwait(false);
        var finalPath = ResolveAndVerifyTargetPath(session.Key);

        // Verify strictly increasing unique part numbers and verify part metadata matches.
        var ordered = new UploadedPartInfo[parts.Count];
        for (var i = 0; i < parts.Count; i++)
        {
            ordered[i] = parts[i] ?? throw new ArgumentException("Parts collection cannot contain null entries.", nameof(parts));
        }

        Array.Sort(ordered, static (a, b) => a.PartNumber.CompareTo(b.PartNumber));
        for (var i = 1; i < ordered.Length; i++)
        {
            if (ordered[i].PartNumber == ordered[i - 1].PartNumber)
            {
                throw new ArgumentException($"Duplicate part number {ordered[i].PartNumber} in CompleteMultipartAsync.", nameof(parts));
            }
        }

        var assembledTemp = Path.Combine(_stagingDirectory, $"mp-{Guid.NewGuid():N}.tmp");
        var moved = false;

        try
        {
            long totalSize = 0;
            string overallSha256;

            using (var hasher = IncrementalHash.CreateHash(HashAlgorithmName.SHA256))
            using (var outStream = new FileStream(
                assembledTemp,
                FileMode.CreateNew,
                FileAccess.Write,
                FileShare.None,
                CopyBufferBytes,
                FileOptions.Asynchronous | FileOptions.SequentialScan))
            {
                var buffer = ArrayPool<byte>.Shared.Rent(CopyBufferBytes);
                try
                {
                    for (var i = 0; i < ordered.Length; i++)
                    {
                        var part = ordered[i];
                        var partPath = Path.Combine(uploadDir, string.Create(CultureInfo.InvariantCulture, $"part-{part.PartNumber:D5}.bin"));
                        var metaPath = Path.Combine(uploadDir, string.Create(CultureInfo.InvariantCulture, $"part-{part.PartNumber:D5}.meta.json"));

                        if (!File.Exists(partPath) || !File.Exists(metaPath))
                        {
                            throw new ObjectStoreException(
                                ObjectStoreErrorKind.NotFound,
                                $"Multipart part {part.PartNumber} for upload '{session.UploadId}' is missing.");
                        }

                        var metaJson = await File.ReadAllBytesAsync(metaPath, ct).ConfigureAwait(false);
                        var storedMeta = JsonSerializer.Deserialize<MultipartPartRecord>(metaJson);
                        if (storedMeta is null || !string.Equals(storedMeta.ETag, part.ETag, StringComparison.Ordinal))
                        {
                            throw new ObjectStoreException(
                                ObjectStoreErrorKind.ChecksumMismatch,
                                $"ETag mismatch for multipart part {part.PartNumber} on upload '{session.UploadId}'.");
                        }

                        using var partStream = new FileStream(
                            partPath,
                            FileMode.Open,
                            FileAccess.Read,
                            FileShare.Read,
                            CopyBufferBytes,
                            FileOptions.Asynchronous | FileOptions.SequentialScan);

                        while (true)
                        {
                            var read = await partStream.ReadAsync(buffer.AsMemory(0, buffer.Length), ct).ConfigureAwait(false);
                            if (read == 0)
                            {
                                break;
                            }

                            totalSize += read;
                            if (totalSize > _options.MaxObjectBytes)
                            {
                                throw new ObjectStoreException(
                                    ObjectStoreErrorKind.SizeLimitExceeded,
                                    $"Assembled multipart object exceeded MaxObjectBytes ({_options.MaxObjectBytes}).");
                            }

                            hasher.AppendData(buffer, 0, read);
                            await outStream.WriteAsync(buffer.AsMemory(0, read), ct).ConfigureAwait(false);
                        }
                    }

                    await outStream.FlushAsync(ct).ConfigureAwait(false);
                    if (_options.FlushToDisk)
                    {
                        outStream.Flush(flushToDisk: true);
                    }
                }
                finally
                {
                    ArrayPool<byte>.Shared.Return(buffer);
                }

                overallSha256 = Convert.ToHexStringLower(hasher.GetHashAndReset());
            }

            var parentDir = Path.GetDirectoryName(finalPath)!;
            EnsureDirectoryChainSafe(parentDir);
            if (Path.Exists(finalPath) && IsReparsePoint(finalPath))
            {
                throw new ObjectStoreException(
                    ObjectStoreErrorKind.PathViolation,
                    $"Target object path for '{session.Key.FullObjectPath}' is a forbidden reparse point.");
            }

            File.Move(assembledTemp, finalPath, overwrite: true);
            moved = true;

            var etag = $"\"{overallSha256}-{ordered.Length}\"";
            var nowUtc = _options.TimeProvider.GetUtcNow();
            await WriteMetadataSidecarAsync(
                session.Key,
                new LocalObjectMetadataRecord(
                    session.Key.FullObjectPath,
                    totalSize,
                    overallSha256,
                    etag,
                    session.ContentType ?? "application/octet-stream",
                    nowUtc),
                ct).ConfigureAwait(false);

            TryDeleteDirectoryQuietly(uploadDir);

            return new ObjectWriteReceipt(
                StoreId,
                session.Key,
                totalSize,
                overallSha256,
                etag,
                VersionId: null,
                DurabilityClass,
                CreatedNew: true);
        }
        catch (IOException ex) when (IsDiskFull(ex))
        {
            throw new ObjectStoreException(
                ObjectStoreErrorKind.DiskFull,
                $"Local storage '{StoreId}' ran out of disk space while completing multipart upload '{session.UploadId}'.",
                innerException: ex);
        }
        finally
        {
            if (!moved)
            {
                TryDeleteFileQuietly(assembledTemp);
            }
        }
    }

    /// <inheritdoc />
    public async ValueTask AbortMultipartAsync(MultipartUploadSession session, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(session);
        if (!string.Equals(session.StoreId, StoreId, StringComparison.Ordinal))
        {
            throw new ArgumentException($"Multipart session belongs to store '{session.StoreId}', not '{StoreId}'.", nameof(session));
        }

        ct.ThrowIfCancellationRequested();

        var uploadDir = GetMultipartSessionDirectory(session.UploadId);
        if (!Directory.Exists(uploadDir))
        {
            return;
        }

        var manifestPath = Path.Combine(uploadDir, "manifest.json");
        if (File.Exists(manifestPath))
        {
            if (IsReparsePoint(manifestPath))
            {
                throw new ObjectStoreException(
                    ObjectStoreErrorKind.PathViolation,
                    $"Multipart manifest for upload '{session.UploadId}' is a forbidden reparse point.");
            }

            MultipartManifestRecord? manifest;
            try
            {
                var raw = await File.ReadAllBytesAsync(manifestPath, ct).ConfigureAwait(false);
                manifest = JsonSerializer.Deserialize<MultipartManifestRecord>(raw);
            }
            catch (JsonException ex)
            {
                throw new ObjectStoreException(
                    ObjectStoreErrorKind.PathViolation,
                    $"Multipart manifest for upload '{session.UploadId}' is corrupted.",
                    innerException: ex);
            }

            if (manifest is null ||
                !string.Equals(manifest.UploadId, session.UploadId, StringComparison.Ordinal) ||
                !string.Equals(manifest.ObjectPath, session.Key.FullObjectPath, StringComparison.Ordinal))
            {
                throw new ObjectStoreException(
                    ObjectStoreErrorKind.PathViolation,
                    $"Multipart session key '{session.Key.FullObjectPath}' does not match manifest for upload '{session.UploadId}'.");
            }
        }

        TryDeleteDirectoryQuietly(uploadDir);
    }

    /// <inheritdoc />
    public async ValueTask<IReadOnlyList<StagedObjectInfo>> ListStagingOrphansAsync(
        DateTimeOffset olderThanUtc,
        int limit = 100,
        CancellationToken ct = default)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(limit);
        ct.ThrowIfCancellationRequested();

        var cutoffUtc = olderThanUtc.ToUniversalTime();
        var results = new List<StagedObjectInfo>();

        // 1. Clean up stale internal .staging/*.tmp files from crashed PutAsync calls.
        if (Directory.Exists(_stagingDirectory) && !IsReparsePoint(_stagingDirectory))
        {
            foreach (var tmpFile in Directory.EnumerateFiles(_stagingDirectory, "*.tmp", SearchOption.TopDirectoryOnly))
            {
                ct.ThrowIfCancellationRequested();
                if (IsReparsePoint(tmpFile))
                {
                    continue;
                }

                try
                {
                    var info = new FileInfo(tmpFile);
                    if (info.Exists && new DateTimeOffset(info.LastWriteTimeUtc, TimeSpan.Zero) < cutoffUtc)
                    {
                        info.Delete();
                    }
                }
                catch (IOException)
                {
                    // File may currently be open by an active writer; leave untouched.
                }
            }
        }

        // 2. Enumerate stale incomplete multipart upload sessions in .multipart/.
        if (Directory.Exists(_multipartDirectory) && !IsReparsePoint(_multipartDirectory) && results.Count < limit)
        {
            foreach (var dir in Directory.EnumerateDirectories(_multipartDirectory))
            {
                ct.ThrowIfCancellationRequested();
                if (results.Count >= limit)
                {
                    break;
                }

                if (IsReparsePoint(dir))
                {
                    continue;
                }

                var manifestPath = Path.Combine(dir, "manifest.json");
                if (!File.Exists(manifestPath) || IsReparsePoint(manifestPath))
                {
                    continue;
                }

                try
                {
                    var manifestInfo = new FileInfo(manifestPath);
                    var lastModUtc = new DateTimeOffset(manifestInfo.LastWriteTimeUtc, TimeSpan.Zero);
                    long totalPartBytes = 0;

                    foreach (var partFile in Directory.EnumerateFiles(dir, "part-*.bin", SearchOption.TopDirectoryOnly))
                    {
                        if (IsReparsePoint(partFile))
                        {
                            continue;
                        }

                        var pf = new FileInfo(partFile);
                        if (pf.Exists)
                        {
                            totalPartBytes += pf.Length;
                            var partMod = new DateTimeOffset(pf.LastWriteTimeUtc, TimeSpan.Zero);
                            if (partMod > lastModUtc)
                            {
                                lastModUtc = partMod;
                            }
                        }
                    }

                    if (lastModUtc >= cutoffUtc)
                    {
                        continue;
                    }

                    var raw = await File.ReadAllBytesAsync(manifestPath, ct).ConfigureAwait(false);
                    var manifest = JsonSerializer.Deserialize<MultipartManifestRecord>(raw);
                    if (manifest is not null && ObjectKey.TryParseFullPath(manifest.ObjectPath, out var parsedKey) && parsedKey is not null)
                    {
                        results.Add(new StagedObjectInfo(
                            StoreId,
                            parsedKey,
                            totalPartBytes,
                            lastModUtc,
                            UploadId: manifest.UploadId));
                    }
                }
                catch (Exception ex) when (ex is IOException or JsonException)
                {
                    // Ignore transient concurrent cleanup/write during orphan scan.
                }
            }
        }

        // 3. Enumerate stale objects stored under tenants/<tenant>/staging/** using a symlink-safe explicit stack walk (WP05-08).
        var tenantsDir = Path.Combine(_rootDirectory, "tenants");
        if (Directory.Exists(tenantsDir) && !IsReparsePoint(tenantsDir) && results.Count < limit)
        {
            foreach (var tenantDir in Directory.EnumerateDirectories(tenantsDir))
            {
                ct.ThrowIfCancellationRequested();
                if (results.Count >= limit)
                {
                    break;
                }

                if (IsReparsePoint(tenantDir))
                {
                    continue;
                }

                var stagingNsDir = Path.Combine(tenantDir, "staging");
                if (!Directory.Exists(stagingNsDir) || IsReparsePoint(stagingNsDir))
                {
                    continue;
                }

                var pendingDirs = new Stack<string>();
                pendingDirs.Push(stagingNsDir);

                while (pendingDirs.Count > 0 && results.Count < limit)
                {
                    ct.ThrowIfCancellationRequested();
                    var currentDir = pendingDirs.Pop();

                    IEnumerable<string> subDirs;
                    IEnumerable<string> files;
                    try
                    {
                        subDirs = Directory.EnumerateDirectories(currentDir, "*", SearchOption.TopDirectoryOnly);
                        files = Directory.EnumerateFiles(currentDir, "*", SearchOption.TopDirectoryOnly);
                    }
                    catch (IOException)
                    {
                        continue;
                    }
                    catch (UnauthorizedAccessException)
                    {
                        continue;
                    }

                    foreach (var subDir in subDirs)
                    {
                        if (!IsReparsePoint(subDir))
                        {
                            pendingDirs.Push(subDir);
                        }
                    }

                    foreach (var file in files)
                    {
                        ct.ThrowIfCancellationRequested();
                        if (results.Count >= limit)
                        {
                            break;
                        }

                        if (IsReparsePoint(file))
                        {
                            continue;
                        }

                        var info = new FileInfo(file);
                        if (!info.Exists)
                        {
                            continue;
                        }

                        var lastModUtc = new DateTimeOffset(info.LastWriteTimeUtc, TimeSpan.Zero);
                        if (lastModUtc >= cutoffUtc)
                        {
                            continue;
                        }

                        var relPath = Path.GetRelativePath(_rootDirectory, file).Replace('\\', '/');
                        if (ObjectKey.TryParseFullPath(relPath, out var parsedKey) && parsedKey is not null)
                        {
                            results.Add(new StagedObjectInfo(StoreId, parsedKey, info.Length, lastModUtc, UploadId: null));
                        }
                    }
                }
            }
        }

        return results;
    }

    /// <inheritdoc />
    public ValueTask<IReadOnlyList<ObjectKey>> ListByPrefixAsync(
        TenantId tenantId,
        string @namespace,
        string keyPrefix,
        int limit = 10_000,
        CancellationToken ct = default)
    {
        if (!tenantId.IsValid)
        {
            throw new ArgumentException("TenantId must be initialized.", nameof(tenantId));
        }

        ArgumentException.ThrowIfNullOrWhiteSpace(@namespace);
        ArgumentNullException.ThrowIfNull(keyPrefix);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(limit);
        ct.ThrowIfCancellationRequested();

        // Validate namespace via ObjectKey rules without allowing traversal.
        var probeKey = new ObjectKey(tenantId, @namespace, "probe");
        var nsDir = Path.GetFullPath(Path.Combine(_rootDirectory, "tenants", probeKey.EscapedTenantId, probeKey.Namespace));
        if (!nsDir.StartsWith(_rootWithSeparator, PathComparison))
        {
            throw new ObjectStoreException(ObjectStoreErrorKind.PathViolation, "Resolved prefix directory escaped RootDirectory.");
        }

        if (!Directory.Exists(nsDir))
        {
            return ValueTask.FromResult<IReadOnlyList<ObjectKey>>([]);
        }

        EnsureExistingPathChainSafe(nsDir);
        var normalizedPrefix = keyPrefix.Replace('\\', '/');
        var results = new List<ObjectKey>();
        var pendingDirs = new Stack<string>();
        pendingDirs.Push(nsDir);

        while (pendingDirs.Count > 0 && results.Count < limit)
        {
            ct.ThrowIfCancellationRequested();
            var currentDir = pendingDirs.Pop();

            IEnumerable<string> subDirs;
            IEnumerable<string> files;
            try
            {
                subDirs = Directory.EnumerateDirectories(currentDir, "*", SearchOption.TopDirectoryOnly);
                files = Directory.EnumerateFiles(currentDir, "*", SearchOption.TopDirectoryOnly);
            }
            catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
            {
                continue;
            }

            foreach (var subDir in subDirs)
            {
                if (!IsReparsePoint(subDir))
                {
                    pendingDirs.Push(subDir);
                }
            }

            foreach (var file in files)
            {
                ct.ThrowIfCancellationRequested();
                if (results.Count >= limit)
                {
                    break;
                }

                if (IsReparsePoint(file))
                {
                    continue;
                }

                var relPath = Path.GetRelativePath(_rootDirectory, file).Replace('\\', '/');
                if (ObjectKey.TryParseFullPath(relPath, out var parsed) &&
                    parsed is not null &&
                    parsed.TenantId == tenantId &&
                    string.Equals(parsed.Namespace, probeKey.Namespace, StringComparison.Ordinal) &&
                    parsed.Key.StartsWith(normalizedPrefix, StringComparison.Ordinal))
                {
                    results.Add(parsed);
                }
            }
        }

        results.Sort();
        return ValueTask.FromResult<IReadOnlyList<ObjectKey>>(results);
    }

    private string ResolveAndVerifyTargetPath(ObjectKey key)
    {
        var osRelative = key.FullObjectPath.Replace('/', Path.DirectorySeparatorChar);
        var combined = Path.GetFullPath(Path.Combine(_rootDirectory, osRelative));
        if (!combined.StartsWith(_rootWithSeparator, PathComparison))
        {
            throw new ObjectStoreException(
                ObjectStoreErrorKind.PathViolation,
                $"Resolved path for '{key.FullObjectPath}' escaped root directory containment.");
        }

        return combined;
    }

    private void EnsureDirectoryChainSafe(string targetDirectory)
    {
        var fullDir = Path.GetFullPath(targetDirectory);
        if (!fullDir.StartsWith(_rootWithSeparator, PathComparison) &&
            !string.Equals(fullDir, _rootDirectory, PathComparison))
        {
            throw new ObjectStoreException(
                ObjectStoreErrorKind.PathViolation,
                "Target directory escaped root directory containment.");
        }

        var relative = Path.GetRelativePath(_rootDirectory, fullDir);
        var current = _rootDirectory;
        foreach (var segment in relative.Split([Path.DirectorySeparatorChar, Path.AltDirectorySeparatorChar], StringSplitOptions.RemoveEmptyEntries))
        {
            if (ObjectKey.IsWindowsReservedSegment(segment))
            {
                throw new ObjectStoreException(
                    ObjectStoreErrorKind.PathViolation,
                    $"Directory segment '{segment}' is a Windows reserved device name.");
            }

            current = Path.Combine(current, segment);
            if (Path.Exists(current))
            {
                if (IsReparsePoint(current))
                {
                    throw new ObjectStoreException(
                        ObjectStoreErrorKind.PathViolation,
                        $"Forbidden symlink or NTFS junction reparse point detected at '{segment}'.");
                }
            }
            else
            {
                Directory.CreateDirectory(current);
            }
        }
    }

    private void EnsureExistingPathChainSafe(string fullTargetPath)
    {
        var relative = Path.GetRelativePath(_rootDirectory, fullTargetPath);
        var current = _rootDirectory;
        foreach (var segment in relative.Split([Path.DirectorySeparatorChar, Path.AltDirectorySeparatorChar], StringSplitOptions.RemoveEmptyEntries))
        {
            current = Path.Combine(current, segment);
            if (!Path.Exists(current))
            {
                break;
            }

            if (IsReparsePoint(current))
            {
                throw new ObjectStoreException(
                    ObjectStoreErrorKind.PathViolation,
                    $"Forbidden symlink or NTFS junction reparse point detected along path segment '{segment}'.");
            }
        }
    }

    private async ValueTask<string> ValidateActiveMultipartSessionAsync(
        MultipartUploadSession session,
        CancellationToken ct)
    {
        if (!string.Equals(session.StoreId, StoreId, StringComparison.Ordinal))
        {
            throw new ArgumentException($"Multipart session belongs to store '{session.StoreId}', not '{StoreId}'.", nameof(session));
        }

        var uploadDir = GetMultipartSessionDirectory(session.UploadId);
        var manifestPath = Path.Combine(uploadDir, "manifest.json");
        if (!File.Exists(manifestPath))
        {
            throw new ObjectStoreException(
                ObjectStoreErrorKind.NotFound,
                $"Multipart upload session '{session.UploadId}' does not exist in local store '{StoreId}'.");
        }

        if (IsReparsePoint(manifestPath))
        {
            throw new ObjectStoreException(
                ObjectStoreErrorKind.PathViolation,
                $"Multipart manifest for upload '{session.UploadId}' is a forbidden reparse point.");
        }

        MultipartManifestRecord? manifest;
        try
        {
            var raw = await File.ReadAllBytesAsync(manifestPath, ct).ConfigureAwait(false);
            manifest = JsonSerializer.Deserialize<MultipartManifestRecord>(raw);
        }
        catch (JsonException ex)
        {
            throw new ObjectStoreException(
                ObjectStoreErrorKind.PathViolation,
                $"Multipart manifest for upload '{session.UploadId}' is corrupted.",
                innerException: ex);
        }

        if (manifest is null ||
            !string.Equals(manifest.UploadId, session.UploadId, StringComparison.Ordinal) ||
            !string.Equals(manifest.ObjectPath, session.Key.FullObjectPath, StringComparison.Ordinal))
        {
            throw new ObjectStoreException(
                ObjectStoreErrorKind.PathViolation,
                $"Multipart session key '{session.Key.FullObjectPath}' does not match manifest for upload '{session.UploadId}'.");
        }

        return uploadDir;
    }

    private string GetMultipartSessionDirectory(string uploadId)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(uploadId);
        if (!ValidUploadIdRegex.IsMatch(uploadId) || ObjectKey.IsWindowsReservedSegment(uploadId))
        {
            throw new ObjectStoreException(
                ObjectStoreErrorKind.PathViolation,
                $"Invalid multipart UploadId '{uploadId}'.");
        }

        if (Path.Exists(_multipartDirectory) && IsReparsePoint(_multipartDirectory))
        {
            throw new ObjectStoreException(
                ObjectStoreErrorKind.PathViolation,
                "Multipart staging root is a forbidden reparse point.");
        }

        var dir = Path.GetFullPath(Path.Combine(_multipartDirectory, uploadId));
        if (!dir.StartsWith(_multipartDirectory + Path.DirectorySeparatorChar, PathComparison))
        {
            throw new ObjectStoreException(
                ObjectStoreErrorKind.PathViolation,
                $"Multipart UploadId '{uploadId}' escaped staging directory.");
        }

        if (Path.Exists(dir) && IsReparsePoint(dir))
        {
            throw new ObjectStoreException(
                ObjectStoreErrorKind.PathViolation,
                $"Multipart upload directory for '{uploadId}' is a forbidden reparse point.");
        }

        return dir;
    }

    private string GetMetadataSidecarPath(ObjectKey key)
    {
        var keyHash = Convert.ToHexStringLower(SHA256.HashData(Encoding.UTF8.GetBytes(key.FullObjectPath)));
        return Path.Combine(_metadataDirectory, $"{keyHash}.json");
    }

    private async ValueTask WriteMetadataSidecarAsync(
        ObjectKey key,
        LocalObjectMetadataRecord record,
        CancellationToken ct)
    {
        var metaPath = GetMetadataSidecarPath(key);
        var bytes = JsonSerializer.SerializeToUtf8Bytes(record);
        await WriteAtomicFileAsync(metaPath, bytes, ct).ConfigureAwait(false);
    }

    private async ValueTask<LocalObjectMetadataRecord?> TryReadMetadataSidecarAsync(ObjectKey key, CancellationToken ct)
    {
        var metaPath = GetMetadataSidecarPath(key);
        if (!File.Exists(metaPath))
        {
            return null;
        }

        try
        {
            var bytes = await File.ReadAllBytesAsync(metaPath, ct).ConfigureAwait(false);
            return JsonSerializer.Deserialize<LocalObjectMetadataRecord>(bytes);
        }
        catch (Exception ex) when (ex is IOException or JsonException)
        {
            return null;
        }
    }

    private async ValueTask<ObjectMetadata> ReadOrComputeExistingMetadataAsync(
        ObjectKey key,
        string finalPath,
        CancellationToken ct)
    {
        var head = await HeadAsync(key, ct).ConfigureAwait(false);
        if (head is not null && !string.IsNullOrEmpty(head.Sha256Hex))
        {
            return head;
        }

        // Fallback if winning concurrent writer hasn't finished writing its .meta sidecar yet: compute directly from committed file.
        using var fs = new FileStream(
            finalPath,
            FileMode.Open,
            FileAccess.Read,
            FileShare.Read,
            CopyBufferBytes,
            FileOptions.Asynchronous | FileOptions.SequentialScan);
        using var hasher = IncrementalHash.CreateHash(HashAlgorithmName.SHA256);
        var buffer = ArrayPool<byte>.Shared.Rent(CopyBufferBytes);
        long total = 0;
        try
        {
            while (true)
            {
                var read = await fs.ReadAsync(buffer.AsMemory(0, buffer.Length), ct).ConfigureAwait(false);
                if (read == 0)
                {
                    break;
                }

                total += read;
                hasher.AppendData(buffer, 0, read);
            }
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(buffer);
        }

        var sha = Convert.ToHexStringLower(hasher.GetHashAndReset());
        var lastMod = new DateTimeOffset(File.GetLastWriteTimeUtc(finalPath), TimeSpan.Zero);
        return new ObjectMetadata(
            StoreId,
            key,
            total,
            sha,
            $"\"{sha}\"",
            VersionId: null,
            head?.ContentType ?? "application/octet-stream",
            DurabilityClass,
            lastMod);
    }

    private async ValueTask<(long SizeBytes, string Sha256Hex)> StreamToTempFileAsync(
        Stream source,
        string tempPath,
        long maxBytes,
        string? expectedSha256,
        CancellationToken ct)
    {
        using var hasher = IncrementalHash.CreateHash(HashAlgorithmName.SHA256);
        using var dest = new FileStream(
            tempPath,
            FileMode.CreateNew,
            FileAccess.Write,
            FileShare.None,
            CopyBufferBytes,
            FileOptions.Asynchronous | FileOptions.SequentialScan);

        var buffer = ArrayPool<byte>.Shared.Rent(CopyBufferBytes);
        long totalBytes = 0;
        try
        {
            while (true)
            {
                var read = await source.ReadAsync(buffer.AsMemory(0, buffer.Length), ct).ConfigureAwait(false);
                if (read == 0)
                {
                    break;
                }

                totalBytes += read;
                if (totalBytes > maxBytes)
                {
                    throw new ObjectStoreException(
                        ObjectStoreErrorKind.SizeLimitExceeded,
                        string.Create(CultureInfo.InvariantCulture, $"Object payload exceeded MaxBytes limit ({maxBytes})."));
                }

                hasher.AppendData(buffer, 0, read);
                await dest.WriteAsync(buffer.AsMemory(0, read), ct).ConfigureAwait(false);
            }

            await dest.FlushAsync(ct).ConfigureAwait(false);
            if (_options.FlushToDisk)
            {
                dest.Flush(flushToDisk: true);
            }
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(buffer);
        }

        var sha256Hex = Convert.ToHexStringLower(hasher.GetHashAndReset());
        if (!string.IsNullOrEmpty(expectedSha256))
        {
            var expectedBytes = Encoding.ASCII.GetBytes(expectedSha256.Trim().ToLowerInvariant());
            var actualBytes = Encoding.ASCII.GetBytes(sha256Hex);
            if (expectedBytes.Length != actualBytes.Length ||
                !CryptographicOperations.FixedTimeEquals(expectedBytes, actualBytes))
            {
                throw new ObjectStoreException(
                    ObjectStoreErrorKind.ChecksumMismatch,
                    $"Object SHA-256 mismatch: expected '{expectedSha256}', computed '{sha256Hex}'.");
            }
        }

        return (totalBytes, sha256Hex);
    }

    private async ValueTask WriteAtomicFileAsync(string targetPath, byte[] bytes, CancellationToken ct)
    {
        var tempPath = Path.Combine(_stagingDirectory, $"meta-{Guid.NewGuid():N}.tmp");
        var moved = false;
        try
        {
            using (var fs = new FileStream(
                tempPath,
                FileMode.CreateNew,
                FileAccess.Write,
                FileShare.None,
                4096,
                FileOptions.Asynchronous))
            {
                await fs.WriteAsync(bytes, ct).ConfigureAwait(false);
                await fs.FlushAsync(ct).ConfigureAwait(false);
                if (_options.FlushToDisk)
                {
                    fs.Flush(flushToDisk: true);
                }
            }

            File.Move(tempPath, targetPath, overwrite: true);
            moved = true;
        }
        finally
        {
            if (!moved)
            {
                TryDeleteFileQuietly(tempPath);
            }
        }
    }

    private void EnsureFreeDiskSpace()
    {
        if (_options.MinFreeDiskBytes <= 0)
        {
            return;
        }

        long availableBytes;
        if (_options.FreeDiskSpaceProvider is not null)
        {
            availableBytes = _options.FreeDiskSpaceProvider();
        }
        else
        {
            var root = Path.GetPathRoot(_rootDirectory);
            if (string.IsNullOrEmpty(root))
            {
                return;
            }

            availableBytes = new DriveInfo(root).AvailableFreeSpace;
        }

        if (availableBytes < _options.MinFreeDiskBytes)
        {
            throw new ObjectStoreException(
                ObjectStoreErrorKind.DiskFull,
                string.Create(
                    CultureInfo.InvariantCulture,
                    $"Local storage '{StoreId}' available free disk space ({availableBytes} bytes) is below MinFreeDiskBytes ({_options.MinFreeDiskBytes} bytes)."));
        }
    }

    private static bool IsReparsePoint(string path)
    {
        try
        {
            return (File.GetAttributes(path) & FileAttributes.ReparsePoint) != 0;
        }
        catch (Exception ex) when (ex is FileNotFoundException or DirectoryNotFoundException)
        {
            return false;
        }
    }

    private static bool IsDiskFull(IOException ex)
    {
        var hr = ex.HResult;
        var low = hr & 0xFFFF;
        return hr == WinErrorDiskFull ||
               hr == WinErrorHandleDiskFull ||
               low == PosixEnospc ||
               low == PosixEdquot;
    }

    private static void TryDeleteFileQuietly(string path)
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
            // Best-effort cleanup.
        }
        catch (UnauthorizedAccessException)
        {
            // Best-effort cleanup.
        }
    }

    private static void TryDeleteDirectoryQuietly(string dir)
    {
        try
        {
            if (Directory.Exists(dir))
            {
                Directory.Delete(dir, recursive: true);
            }
        }
        catch (IOException)
        {
            // Best-effort cleanup.
        }
        catch (UnauthorizedAccessException)
        {
            // Best-effort cleanup.
        }
    }

    private sealed record LocalObjectMetadataRecord(
        string ObjectPath,
        long SizeBytes,
        string Sha256Hex,
        string ETag,
        string ContentType,
        DateTimeOffset LastModifiedUtc);

    private sealed record MultipartManifestRecord(
        string UploadId,
        string ObjectPath,
        string ContentType,
        DateTimeOffset StartedAtUtc);

    private sealed record MultipartPartRecord(
        int PartNumber,
        string ETag,
        long SizeBytes,
        string Sha256Hex);

    /// <summary>
    /// Forward-only <see cref="Stream"/> reading strictly <c>[baseOffset, baseOffset + totalLength)</c> via <see cref="RandomAccess"/>.
    /// </summary>
    private sealed class BoundedRandomAccessReadStream(
        SafeFileHandle handle,
        long baseOffset,
        long totalLength) : Stream
    {
        private long _position;
        private int _disposed;

        public override bool CanRead => Volatile.Read(ref _disposed) == 0;
        public override bool CanSeek => false;
        public override bool CanWrite => false;
        public override long Length => totalLength;
        public override long Position
        {
            get => _position;
            set => throw new NotSupportedException();
        }

        public override void Flush()
        {
        }

        public override int Read(byte[] buffer, int offset, int count)
        {
            ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
            var remaining = totalLength - _position;
            if (remaining <= 0 || count <= 0)
            {
                return 0;
            }

            var toRead = (int)Math.Min(count, remaining);
            var read = RandomAccess.Read(handle, buffer.AsSpan(offset, toRead), baseOffset + _position);
            _position += read;
            return read;
        }

        public override async ValueTask<int> ReadAsync(Memory<byte> buffer, CancellationToken cancellationToken = default)
        {
            ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
            var remaining = totalLength - _position;
            if (remaining <= 0 || buffer.IsEmpty)
            {
                return 0;
            }

            var toRead = (int)Math.Min(buffer.Length, remaining);
            var read = await RandomAccess.ReadAsync(handle, buffer[..toRead], baseOffset + _position, cancellationToken).ConfigureAwait(false);
            _position += read;
            return read;
        }

        public override Task<int> ReadAsync(byte[] buffer, int offset, int count, CancellationToken cancellationToken) =>
            ReadAsync(buffer.AsMemory(offset, count), cancellationToken).AsTask();

        public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();
        public override void SetLength(long value) => throw new NotSupportedException();
        public override void Write(byte[] buffer, int offset, int count) => throw new NotSupportedException();

        protected override void Dispose(bool disposing)
        {
            if (Interlocked.Exchange(ref _disposed, 1) == 0)
            {
                handle.Dispose();
            }

            base.Dispose(disposing);
        }
    }
}
