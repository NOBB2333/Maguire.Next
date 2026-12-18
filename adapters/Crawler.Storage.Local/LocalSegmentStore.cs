using System.Buffers;
using System.Collections.Concurrent;
using System.Globalization;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using System.Text.RegularExpressions;
using Crawler.Abstractions.Assets;
using Crawler.Abstractions.Frontier;
using Crawler.Abstractions.Identifiers;
using Crawler.Abstractions.Ports;
using Microsoft.Win32.SafeHandles;

namespace Crawler.Storage.Local;

/// <summary>
/// Durable local NVMe/filesystem implementation of <see cref="ISegmentStore"/> and <see cref="ISegmentReclaimer"/>
/// enforcing strict root containment, symlink/NTFS-junction reparse-point rejection, Windows reserved filename rejection,
/// bounded striped lock pooling (zero per-segment lock leak, P18), fsync-then-atomic-move sealing (<c>.seg.tmp -&gt; .seg</c>),
/// true <see cref="RandomAccess"/> range reads (<c>FileShare.Read | FileShare.Delete</c>), atomic manifest publication
/// (<c>.manifest.tmp -&gt; .manifest.json</c>), and full SHA-256 recovery verification ignoring unsealed staging orphans
/// (TECHNICAL-SPEC.md §7.3, R11, R12, R16).
/// </summary>
public sealed partial class LocalSegmentStore : ISegmentStore, ISegmentReclaimer, IDisposable
{
    private const int CopyBufferBytes = 64 * 1024;
    private const int LockStripeCount = 64;
    private const int WinErrorDiskFull = unchecked((int)0x80070070);
    private const int WinErrorHandleDiskFull = unchecked((int)0x80070027);
    private const int PosixEnospc = 28;
    private const int PosixEdquot = 122;

    private static readonly StringComparison PathComparison = OperatingSystem.IsWindows()
        ? StringComparison.OrdinalIgnoreCase
        : StringComparison.Ordinal;

    private static readonly JsonSerializerOptions JsonOptions = new(JsonSerializerDefaults.Web);

    private readonly LocalSegmentStoreOptions _options;
    private readonly string _rootDirectory;
    private readonly string _rootWithSeparator;
    private readonly SemaphoreSlim[] _stripeLocks;
    private readonly ConcurrentDictionary<(int PartitionId, string SegmentId), long> _stagingAppendCounts = new();
    private int _disposed;

    /// <summary>Initializes a validated <see cref="LocalSegmentStore"/>.</summary>
    public LocalSegmentStore(LocalSegmentStoreOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);
        options.Validate();

        _options = options;
        _rootDirectory = Path.GetFullPath(options.RootDirectory).TrimEnd(Path.DirectorySeparatorChar, Path.AltDirectorySeparatorChar);
        if (Directory.Exists(_rootDirectory) && IsReparsePoint(_rootDirectory))
        {
            throw new ObjectStoreException(
                ObjectStoreErrorKind.PathViolation,
                "Configured LocalSegmentStore RootDirectory must not be a symlink or NTFS junction reparse point.");
        }

        Directory.CreateDirectory(_rootDirectory);
        _rootWithSeparator = _rootDirectory + Path.DirectorySeparatorChar;
        _stripeLocks = new SemaphoreSlim[LockStripeCount];
        for (var i = 0; i < LockStripeCount; i++)
        {
            _stripeLocks[i] = new SemaphoreSlim(1, 1);
        }
    }

    /// <summary>Gets the unique store identifier.</summary>
    public string StoreId => _options.StoreId;

    /// <summary>Gets the canonical root directory path.</summary>
    public string RootDirectory => _rootDirectory;

    /// <summary>Resolves the canonical sealed file path for <paramref name="partitionId"/> and <paramref name="segmentId"/>.</summary>
    public string GetSealedSegmentPath(PartitionId partitionId, string segmentId)
    {
        var validated = ValidateSegmentId(segmentId);
        return ResolveContainedPath(GetPartitionRelativeDir(partitionId), "sealed", $"{validated}.seg");
    }

    /// <summary>Resolves the canonical staging file path for <paramref name="partitionId"/> and <paramref name="segmentId"/>.</summary>
    public string GetStagingSegmentPath(PartitionId partitionId, string segmentId)
    {
        var validated = ValidateSegmentId(segmentId);
        return ResolveContainedPath(GetPartitionRelativeDir(partitionId), "staging", $"{validated}.seg.tmp");
    }

    /// <summary>Resolves the canonical manifest file path for <paramref name="partitionId"/> and <paramref name="segmentId"/>.</summary>
    public string GetManifestPath(PartitionId partitionId, string segmentId)
    {
        var validated = ValidateSegmentId(segmentId);
        return ResolveContainedPath(GetPartitionRelativeDir(partitionId), "manifests", $"{validated}.manifest.json");
    }

    /// <inheritdoc />
    public async ValueTask<long> AppendAsync(
        PartitionId partitionId,
        string segmentId,
        ReadOnlyMemory<byte> recordBytes,
        CancellationToken ct = default)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        var validated = ValidateSegmentId(segmentId);
        ct.ThrowIfCancellationRequested();
        EnsureFreeDiskSpace();

        var stagingPath = ResolveContainedPath(GetPartitionRelativeDir(partitionId), "staging", $"{validated}.seg.tmp");
        var sealedPath = ResolveContainedPath(GetPartitionRelativeDir(partitionId), "sealed", $"{validated}.seg");
        var key = (partitionId.Value, validated);
        var gate = GetStripeLock(partitionId, validated);

        await gate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            EnsureDirectoryChainSafe(Path.GetDirectoryName(stagingPath)!);
            EnsureExistingPathChainSafe(sealedPath);
            if (File.Exists(sealedPath))
            {
                throw new InvalidOperationException($"Segment '{validated}' in partition {partitionId} is already sealed and immutable.");
            }

            if (Path.Exists(stagingPath) && IsReparsePoint(stagingPath))
            {
                throw new ObjectStoreException(
                    ObjectStoreErrorKind.PathViolation,
                    $"Staging segment path for '{validated}' is a forbidden reparse point.");
            }

            try
            {
                using var fs = new FileStream(
                    stagingPath,
                    FileMode.OpenOrCreate,
                    FileAccess.ReadWrite,
                    FileShare.None,
                    CopyBufferBytes,
                    FileOptions.Asynchronous);

                var offset = fs.Length;
                if (recordBytes.Length > _options.MaxSegmentBytes - offset)
                {
                    throw new ObjectStoreException(
                        ObjectStoreErrorKind.SizeLimitExceeded,
                        $"Staging segment '{validated}' would exceed MaxSegmentBytes ({_options.MaxSegmentBytes}).");
                }

                fs.Seek(offset, SeekOrigin.Begin);
                if (!recordBytes.IsEmpty)
                {
                    await fs.WriteAsync(recordBytes, ct).ConfigureAwait(false);
                }

                await fs.FlushAsync(ct).ConfigureAwait(false);
                _stagingAppendCounts.AddOrUpdate(key, 1L, static (_, prev) => prev + 1L);
                return offset;
            }
            catch (IOException ex) when (IsDiskFull(ex))
            {
                throw new ObjectStoreException(
                    ObjectStoreErrorKind.DiskFull,
                    $"Local segment store '{StoreId}' ran out of disk space while appending to '{validated}'.",
                    innerException: ex);
            }
        }
        finally
        {
            gate.Release();
        }
    }

    /// <inheritdoc />
    public async ValueTask<SegmentManifest> SealAsync(
        PartitionId partitionId,
        string segmentId,
        CancellationToken ct = default)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        var validated = ValidateSegmentId(segmentId);
        ct.ThrowIfCancellationRequested();
        EnsureFreeDiskSpace();

        var stagingPath = ResolveContainedPath(GetPartitionRelativeDir(partitionId), "staging", $"{validated}.seg.tmp");
        var sealedPath = ResolveContainedPath(GetPartitionRelativeDir(partitionId), "sealed", $"{validated}.seg");
        var key = (partitionId.Value, validated);
        var gate = GetStripeLock(partitionId, validated);

        await gate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            EnsureExistingPathChainSafe(stagingPath);
            EnsureDirectoryChainSafe(Path.GetDirectoryName(sealedPath)!);

            if (!File.Exists(stagingPath))
            {
                // WP06-11: Idempotent SealAsync retry when already sealed and staging file was already moved!
                if (File.Exists(sealedPath))
                {
                    if (IsReparsePoint(sealedPath))
                    {
                        throw new ObjectStoreException(
                            ObjectStoreErrorKind.PathViolation,
                            $"Sealed segment path for '{validated}' is a forbidden reparse point.");
                    }

                    var existingLen = new FileInfo(sealedPath).Length;
                    var existingSha = await ComputeFileSha256HexAsync(sealedPath, ct).ConfigureAwait(false);
                    var existingCount = _stagingAppendCounts.TryRemove(key, out var c) ? c : 0L;
                    return new SegmentManifest(
                        validated,
                        partitionId,
                        FormatVersion: 1,
                        RecordCount: existingCount,
                        TotalBytes: existingLen,
                        Sha256Hex: existingSha,
                        Generation: 1,
                        SealedAtUtc: _options.TimeProvider.GetUtcNow());
                }

                throw new ObjectStoreException(
                    ObjectStoreErrorKind.NotFound,
                    $"Staging segment '{validated}' in partition {partitionId} does not exist.");
            }

            if (IsReparsePoint(stagingPath) || (Path.Exists(sealedPath) && IsReparsePoint(sealedPath)))
            {
                throw new ObjectStoreException(
                    ObjectStoreErrorKind.PathViolation,
                    $"Segment path for '{validated}' is a forbidden reparse point.");
            }

            long totalBytes;
            string sha256Hex;
            try
            {
                using var fs = new FileStream(
                    stagingPath,
                    FileMode.Open,
                    FileAccess.ReadWrite,
                    FileShare.None,
                    CopyBufferBytes,
                    FileOptions.Asynchronous | FileOptions.SequentialScan);

                await fs.FlushAsync(ct).ConfigureAwait(false);
                if (_options.FlushToDisk)
                {
                    fs.Flush(flushToDisk: true);
                }

                totalBytes = fs.Length;
                fs.Seek(0, SeekOrigin.Begin);
                sha256Hex = await ComputeSha256HexAsync(fs, ct).ConfigureAwait(false);
            }
            catch (IOException ex) when (IsDiskFull(ex))
            {
                throw new ObjectStoreException(
                    ObjectStoreErrorKind.DiskFull,
                    $"Local segment store '{StoreId}' ran out of disk space while sealing '{validated}'.",
                    innerException: ex);
            }

            try
            {
                File.Move(stagingPath, sealedPath, overwrite: false);
            }
            catch (IOException ex) when (!IsDiskFull(ex) && File.Exists(sealedPath))
            {
                var existingInfo = new FileInfo(sealedPath);
                var existingSha = await ComputeFileSha256HexAsync(sealedPath, ct).ConfigureAwait(false);
                if (existingInfo.Length != totalBytes || !FixedTimeEqualsAscii(existingSha, sha256Hex))
                {
                    throw new ObjectStoreException(
                        ObjectStoreErrorKind.AlreadyExists,
                        $"Sealed segment '{validated}' already exists with different bytes.",
                        innerException: ex);
                }

                TryDeleteFileQuietly(stagingPath);
            }
            catch (IOException ex) when (IsDiskFull(ex))
            {
                throw new ObjectStoreException(
                    ObjectStoreErrorKind.DiskFull,
                    $"Local segment store '{StoreId}' ran out of disk space while finalizing '{validated}'.",
                    innerException: ex);
            }

            var appendCount = _stagingAppendCounts.TryRemove(key, out var tracked) ? tracked : 0L;
            return new SegmentManifest(
                validated,
                partitionId,
                FormatVersion: 1,
                RecordCount: appendCount,
                TotalBytes: totalBytes,
                Sha256Hex: sha256Hex,
                Generation: 1,
                SealedAtUtc: _options.TimeProvider.GetUtcNow());
        }
        finally
        {
            gate.Release();
        }
    }

    /// <inheritdoc />
    public async ValueTask<ReadOnlyMemory<byte>> ReadRangeAsync(
        SegmentManifest manifest,
        long offset,
        int length,
        CancellationToken ct = default)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        ArgumentNullException.ThrowIfNull(manifest);
        ArgumentOutOfRangeException.ThrowIfNegative(offset);
        ArgumentOutOfRangeException.ThrowIfNegative(length);

        // WP06-07: Overflow-safe range bounds check.
        if (offset > manifest.TotalBytes || length > manifest.TotalBytes - offset)
        {
            throw new ArgumentOutOfRangeException(
                nameof(length),
                length,
                $"Requested range [{offset}, +{length}) exceeds manifest TotalBytes ({manifest.TotalBytes}).");
        }

        ct.ThrowIfCancellationRequested();
        var validated = ValidateSegmentId(manifest.SegmentId);
        var sealedPath = ResolveContainedPath(GetPartitionRelativeDir(manifest.PartitionId), "sealed", $"{validated}.seg");
        EnsureExistingPathChainSafe(sealedPath);

        if (!File.Exists(sealedPath))
        {
            throw new ObjectStoreException(
                ObjectStoreErrorKind.NotFound,
                $"Sealed segment '{validated}' in partition {manifest.PartitionId} was not found.");
        }

        if (length == 0)
        {
            return ReadOnlyMemory<byte>.Empty;
        }

        SafeFileHandle handle;
        try
        {
            handle = File.OpenHandle(
                sealedPath,
                FileMode.Open,
                FileAccess.Read,
                FileShare.Read | FileShare.Delete,
                FileOptions.Asynchronous);
        }
        catch (FileNotFoundException ex)
        {
            throw new ObjectStoreException(
                ObjectStoreErrorKind.NotFound,
                $"Sealed segment '{validated}' in partition {manifest.PartitionId} was not found.",
                innerException: ex);
        }

        using (handle)
        {
            var actualLength = RandomAccess.GetLength(handle);
            if (actualLength != manifest.TotalBytes)
            {
                throw new InvalidDataException(
                    $"Sealed segment '{validated}' on-disk size ({actualLength}) disagrees with manifest TotalBytes ({manifest.TotalBytes}).");
            }

            var buffer = new byte[length];
            var totalRead = 0;
            while (totalRead < length)
            {
                var read = await RandomAccess
                    .ReadAsync(handle, buffer.AsMemory(totalRead, length - totalRead), offset + totalRead, ct)
                    .ConfigureAwait(false);
                if (read == 0)
                {
                    throw new InvalidDataException(
                        $"Unexpected EOF reading sealed segment '{validated}' range [{offset}, +{length}).");
                }

                totalRead += read;
            }

            return buffer;
        }
    }

    /// <inheritdoc />
    public async ValueTask PublishManifestAsync(SegmentManifest manifest, CancellationToken ct = default)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        ArgumentNullException.ThrowIfNull(manifest);
        if (string.IsNullOrWhiteSpace(manifest.Sha256Hex))
        {
            throw new ArgumentException("SegmentManifest.Sha256Hex must not be null or whitespace.", nameof(manifest));
        }

        ct.ThrowIfCancellationRequested();
        EnsureFreeDiskSpace();

        var validated = ValidateSegmentId(manifest.SegmentId);
        var sealedPath = ResolveContainedPath(GetPartitionRelativeDir(manifest.PartitionId), "sealed", $"{validated}.seg");
        var manifestPath = ResolveContainedPath(GetPartitionRelativeDir(manifest.PartitionId), "manifests", $"{validated}.manifest.json");
        var manifestTmpPath = ResolveContainedPath(
            GetPartitionRelativeDir(manifest.PartitionId),
            "manifests",
            $"{validated}.{Guid.NewGuid():N}.manifest.tmp");

        EnsureExistingPathChainSafe(sealedPath);
        EnsureDirectoryChainSafe(Path.GetDirectoryName(manifestPath)!);

        if (!File.Exists(sealedPath))
        {
            throw new ObjectStoreException(
                ObjectStoreErrorKind.NotFound,
                $"Cannot publish manifest for '{validated}': sealed segment file does not exist.");
        }

        var fileInfo = new FileInfo(sealedPath);
        if (fileInfo.Length != manifest.TotalBytes)
        {
            throw new InvalidDataException(
                $"Cannot publish manifest for '{validated}': sealed segment size ({fileInfo.Length}) != TotalBytes ({manifest.TotalBytes}).");
        }

        var actualSha = await ComputeFileSha256HexAsync(sealedPath, ct).ConfigureAwait(false);
        if (!FixedTimeEqualsAscii(actualSha, manifest.Sha256Hex.Trim().ToLowerInvariant()))
        {
            throw new ObjectStoreException(
                ObjectStoreErrorKind.ChecksumMismatch,
                $"Cannot publish manifest for '{validated}': sealed segment SHA-256 mismatch.");
        }

        var moved = false;
        try
        {
            var payload = JsonSerializer.SerializeToUtf8Bytes(manifest, JsonOptions);
            using (var fs = new FileStream(
                manifestTmpPath,
                FileMode.CreateNew,
                FileAccess.Write,
                FileShare.None,
                4096,
                FileOptions.Asynchronous))
            {
                await fs.WriteAsync(payload, ct).ConfigureAwait(false);
                await fs.FlushAsync(ct).ConfigureAwait(false);
                if (_options.FlushToDisk)
                {
                    fs.Flush(flushToDisk: true);
                }
            }

            if (Path.Exists(manifestPath) && IsReparsePoint(manifestPath))
            {
                throw new ObjectStoreException(
                    ObjectStoreErrorKind.PathViolation,
                    $"Manifest target path for '{validated}' is a forbidden reparse point.");
            }

            File.Move(manifestTmpPath, manifestPath, overwrite: true);
            moved = true;
        }
        catch (IOException ex) when (IsDiskFull(ex))
        {
            throw new ObjectStoreException(
                ObjectStoreErrorKind.DiskFull,
                $"Local segment store '{StoreId}' ran out of disk space while publishing manifest '{validated}'.",
                innerException: ex);
        }
        finally
        {
            if (!moved)
            {
                TryDeleteFileQuietly(manifestTmpPath);
            }
        }
    }

    /// <inheritdoc />
    public async ValueTask<IReadOnlyList<SegmentManifest>> RecoverManifestsAsync(
        PartitionId partitionId,
        CancellationToken ct = default)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        ct.ThrowIfCancellationRequested();

        var manifestsDir = ResolveContainedPath(GetPartitionRelativeDir(partitionId), "manifests");
        if (!Directory.Exists(manifestsDir))
        {
            return [];
        }

        EnsureExistingPathChainSafe(manifestsDir);
        var recovered = new List<SegmentManifest>();

        foreach (var manifestFile in Directory
            .EnumerateFiles(manifestsDir, "*.manifest.json", SearchOption.TopDirectoryOnly)
            .OrderBy(static p => p, StringComparer.Ordinal))
        {
            ct.ThrowIfCancellationRequested();
            if (IsReparsePoint(manifestFile))
            {
                continue;
            }

            SegmentManifest? manifest;
            try
            {
                var raw = await File.ReadAllBytesAsync(manifestFile, ct).ConfigureAwait(false);
                manifest = JsonSerializer.Deserialize<SegmentManifest>(raw, JsonOptions);
            }
            catch (Exception ex) when (ex is IOException or JsonException)
            {
                continue;
            }

            // WP06-10: Null-safe guard against corrupt manifest JSON missing Sha256Hex or SegmentId.
            if (manifest is null ||
                manifest.PartitionId != partitionId ||
                string.IsNullOrWhiteSpace(manifest.SegmentId) ||
                string.IsNullOrWhiteSpace(manifest.Sha256Hex))
            {
                continue;
            }

            string validatedId;
            try
            {
                validatedId = ValidateSegmentId(manifest.SegmentId);
            }
            catch (Exception ex) when (ex is ArgumentException or ObjectStoreException)
            {
                continue;
            }

            var sealedPath = ResolveContainedPath(GetPartitionRelativeDir(partitionId), "sealed", $"{validatedId}.seg");
            if (!File.Exists(sealedPath) || IsReparsePoint(sealedPath))
            {
                continue;
            }

            try
            {
                var info = new FileInfo(sealedPath);
                if (info.Length != manifest.TotalBytes)
                {
                    continue;
                }

                var actualSha = await ComputeFileSha256HexAsync(sealedPath, ct).ConfigureAwait(false);
                if (!FixedTimeEqualsAscii(actualSha, manifest.Sha256Hex.Trim().ToLowerInvariant()))
                {
                    continue;
                }

                recovered.Add(manifest);
            }
            catch (IOException)
            {
                continue;
            }
        }

        return recovered;
    }

    /// <inheritdoc />
    public async ValueTask<bool> DeleteSealedSegmentAsync(
        SegmentManifest manifest,
        CancellationToken ct = default)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        ArgumentNullException.ThrowIfNull(manifest);
        ct.ThrowIfCancellationRequested();

        var validated = ValidateSegmentId(manifest.SegmentId);
        var sealedPath = ResolveContainedPath(GetPartitionRelativeDir(manifest.PartitionId), "sealed", $"{validated}.seg");
        var manifestPath = ResolveContainedPath(GetPartitionRelativeDir(manifest.PartitionId), "manifests", $"{validated}.manifest.json");
        var gate = GetStripeLock(manifest.PartitionId, validated);

        await gate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            EnsureExistingPathChainSafe(manifestPath);
            EnsureExistingPathChainSafe(sealedPath);

            var deleted = false;
            // WP06-11: Delete manifest BEFORE sealed segment so a crash mid-delete never leaves a dangling manifest!
            if (File.Exists(manifestPath))
            {
                try
                {
                    File.Delete(manifestPath);
                    deleted = true;
                }
                catch (FileNotFoundException)
                {
                    // Concurrent deletion already removed the manifest.
                }
            }

            if (File.Exists(sealedPath))
            {
                try
                {
                    File.Delete(sealedPath);
                    deleted = true;
                }
                catch (FileNotFoundException)
                {
                    // Concurrent deletion already removed the segment file.
                }
            }

            _stagingAppendCounts.TryRemove((manifest.PartitionId.Value, validated), out _);
            return deleted;
        }
        finally
        {
            gate.Release();
        }
    }

    /// <inheritdoc />
    public void Dispose()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
        {
            return;
        }

        _stagingAppendCounts.Clear();
        for (var i = 0; i < _stripeLocks.Length; i++)
        {
            _stripeLocks[i].Dispose();
        }
    }

    private SemaphoreSlim GetStripeLock(PartitionId partitionId, string validatedSegmentId)
    {
        unchecked
        {
            var hash = (uint)partitionId.Value * 16777619u;
            for (var i = 0; i < validatedSegmentId.Length; i++)
            {
                hash ^= validatedSegmentId[i];
                hash *= 16777619u;
            }

            return _stripeLocks[(int)(hash & (LockStripeCount - 1))];
        }
    }

    private static string GetPartitionRelativeDir(PartitionId partitionId) =>
        string.Create(CultureInfo.InvariantCulture, $"p-{partitionId.Value}");

    private string ResolveContainedPath(params string[] segments)
    {
        var combined = _rootDirectory;
        for (var i = 0; i < segments.Length; i++)
        {
            combined = Path.Combine(combined, segments[i]);
        }

        var full = Path.GetFullPath(combined);
        if (!full.StartsWith(_rootWithSeparator, PathComparison))
        {
            throw new ObjectStoreException(
                ObjectStoreErrorKind.PathViolation,
                "Resolved local segment path escaped configured RootDirectory.");
        }

        return full;
    }

    private void EnsureDirectoryChainSafe(string directoryPath)
    {
        var relative = Path.GetRelativePath(_rootDirectory, directoryPath);
        var current = _rootDirectory;
        foreach (var seg in relative.Split([Path.DirectorySeparatorChar, Path.AltDirectorySeparatorChar], StringSplitOptions.RemoveEmptyEntries))
        {
            current = Path.Combine(current, seg);
            if (Path.Exists(current))
            {
                if (IsReparsePoint(current))
                {
                    throw new ObjectStoreException(
                        ObjectStoreErrorKind.PathViolation,
                        $"Forbidden symlink or NTFS junction reparse point detected at '{seg}'.");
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
        foreach (var seg in relative.Split([Path.DirectorySeparatorChar, Path.AltDirectorySeparatorChar], StringSplitOptions.RemoveEmptyEntries))
        {
            current = Path.Combine(current, seg);
            if (!Path.Exists(current))
            {
                break;
            }

            if (IsReparsePoint(current))
            {
                throw new ObjectStoreException(
                    ObjectStoreErrorKind.PathViolation,
                    $"Forbidden symlink or NTFS junction reparse point detected at '{seg}'.");
            }
        }
    }

    private void EnsureFreeDiskSpace()
    {
        if (_options.MinFreeDiskBytes <= 0)
        {
            return;
        }

        long available;
        if (_options.FreeDiskSpaceProvider is not null)
        {
            available = _options.FreeDiskSpaceProvider();
        }
        else
        {
            var root = Path.GetPathRoot(_rootDirectory);
            if (string.IsNullOrEmpty(root))
            {
                return;
            }

            available = new DriveInfo(root).AvailableFreeSpace;
        }

        if (available < _options.MinFreeDiskBytes)
        {
            throw new ObjectStoreException(
                ObjectStoreErrorKind.DiskFull,
                string.Create(
                    CultureInfo.InvariantCulture,
                    $"Local segment store '{StoreId}' free space ({available} bytes) is below MinFreeDiskBytes ({_options.MinFreeDiskBytes})."));
        }
    }

    private static string ValidateSegmentId(string segmentId)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(segmentId);
        var trimmed = segmentId.Trim();
        if (!ValidSegmentIdRegex().IsMatch(trimmed) ||
            trimmed.Contains("..", StringComparison.Ordinal) ||
            trimmed.EndsWith('.') ||
            ObjectKey.IsWindowsReservedSegment(trimmed))
        {
            throw new ObjectStoreException(
                ObjectStoreErrorKind.PathViolation,
                $"SegmentId '{segmentId}' contains forbidden characters, path traversal, or a Windows reserved device name.");
        }

        return trimmed;
    }

    private static async ValueTask<string> ComputeFileSha256HexAsync(string filePath, CancellationToken ct)
    {
        using var fs = new FileStream(
            filePath,
            FileMode.Open,
            FileAccess.Read,
            FileShare.Read | FileShare.Delete,
            CopyBufferBytes,
            FileOptions.Asynchronous | FileOptions.SequentialScan);
        return await ComputeSha256HexAsync(fs, ct).ConfigureAwait(false);
    }

    private static async ValueTask<string> ComputeSha256HexAsync(Stream stream, CancellationToken ct)
    {
        using var hasher = IncrementalHash.CreateHash(HashAlgorithmName.SHA256);
        var buffer = ArrayPool<byte>.Shared.Rent(CopyBufferBytes);
        try
        {
            while (true)
            {
                var read = await stream.ReadAsync(buffer.AsMemory(0, buffer.Length), ct).ConfigureAwait(false);
                if (read == 0)
                {
                    break;
                }

                hasher.AppendData(buffer, 0, read);
            }
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(buffer);
        }

        return Convert.ToHexStringLower(hasher.GetHashAndReset());
    }

    private static bool FixedTimeEqualsAscii(string left, string right)
    {
        var a = Encoding.ASCII.GetBytes(left);
        var b = Encoding.ASCII.GetBytes(right);
        return a.Length == b.Length && CryptographicOperations.FixedTimeEquals(a, b);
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
    }

    [GeneratedRegex("^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$", RegexOptions.CultureInvariant)]
    private static partial Regex ValidSegmentIdRegex();
}
