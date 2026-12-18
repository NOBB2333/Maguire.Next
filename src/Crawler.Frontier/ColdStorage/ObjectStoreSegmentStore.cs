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

namespace Crawler.Frontier.ColdStorage;

/// <summary>
/// <see cref="ISegmentStore"/> and <see cref="ISegmentReclaimer"/> adapter layered cleanly over ANY <see cref="IObjectStore"/>
/// (<c>LocalFileSystemObjectStore</c>, <c>S3ObjectStore</c>, etc.) (TECHNICAL-SPEC.md §7.3, §12.5.2).
/// Buffers unsealed appends to bounded local staging temp files (never unbounded RAM), enforces reparse-point safety and
/// bounded striped locks (P18), uploads sealed immutable segments with capability-aware conditional create and SHA-256 +
/// <see cref="IObjectStore.HeadAsync"/> verification, delegates range reads directly to <see cref="IObjectStore.GetRangeAsync"/>,
/// and recovers published per-segment manifests without shared mutable catalog lost updates when <see cref="IObjectStorePrefixLister"/>
/// is supported (or via strict transient-error-preserving catalog fallback otherwise).
/// </summary>
public sealed partial class ObjectStoreSegmentStore : ISegmentStore, ISegmentReclaimer, IDisposable
{
    private const int CopyBufferBytes = 64 * 1024;
    private const int SegmentLockStripeCount = 64;
    private const int PartitionLockStripeCount = 64;
    private const string ManifestSuffix = ".manifest.json";
    private static readonly JsonSerializerOptions JsonOptions = new(JsonSerializerDefaults.Web);

    private readonly IObjectStore _objectStore;
    private readonly TenantId _tenantId;
    private readonly string _stagingDirectory;
    private readonly bool _ownsStagingDirectory;
    private readonly TimeProvider _timeProvider;
    private readonly long _maxSegmentBytes;
    private readonly SemaphoreSlim[] _segmentLocks;
    private readonly SemaphoreSlim[] _partitionCatalogLocks;
    private readonly ConcurrentDictionary<(int PartitionId, string SegmentId), StagingSegmentState> _stagingStates = new();
    private int _disposed;

    /// <summary>
    /// Initializes a new <see cref="ObjectStoreSegmentStore"/> targeting <paramref name="objectStore"/> within
    /// <paramref name="tenantId"/> isolation scope.
    /// </summary>
    public ObjectStoreSegmentStore(
        IObjectStore objectStore,
        TenantId tenantId,
        string? stagingDirectory = null,
        TimeProvider? timeProvider = null,
        long maxSegmentBytes = 512L * 1024 * 1024)
    {
        ArgumentNullException.ThrowIfNull(objectStore);
        if (!tenantId.IsValid)
        {
            throw new ArgumentException("TenantId must be initialized.", nameof(tenantId));
        }

        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maxSegmentBytes);

        _objectStore = objectStore;
        _tenantId = tenantId;
        _timeProvider = timeProvider ?? TimeProvider.System;
        _maxSegmentBytes = maxSegmentBytes;

        if (string.IsNullOrWhiteSpace(stagingDirectory))
        {
            _stagingDirectory = Path.Combine(Path.GetTempPath(), $"crawler-objseg-{Guid.NewGuid():N}");
            _ownsStagingDirectory = true;
        }
        else
        {
            _stagingDirectory = Path.GetFullPath(stagingDirectory)
                .TrimEnd(Path.DirectorySeparatorChar, Path.AltDirectorySeparatorChar);
            _ownsStagingDirectory = false;
        }

        EnsureDirectoryChainHasNoReparsePoint(_stagingDirectory);
        Directory.CreateDirectory(_stagingDirectory);
        EnsureDirectoryChainHasNoReparsePoint(_stagingDirectory);

        _segmentLocks = CreateLockPool(SegmentLockStripeCount);
        _partitionCatalogLocks = CreateLockPool(PartitionLockStripeCount);
    }

    /// <summary>Gets the underlying object storage backend identifier.</summary>
    public string StoreId => _objectStore.StoreId;

    /// <summary>Builds the canonical tenant-isolated <see cref="ObjectKey"/> for a sealed segment.</summary>
    public ObjectKey GetSegmentObjectKey(PartitionId partitionId, string segmentId)
    {
        var validated = ValidateSegmentId(segmentId);
        return new ObjectKey(_tenantId, "segments", string.Create(CultureInfo.InvariantCulture, $"p-{partitionId.Value}/{validated}.seg"));
    }

    /// <summary>Builds the canonical tenant-isolated <see cref="ObjectKey"/> for an individual segment manifest.</summary>
    public ObjectKey GetManifestObjectKey(PartitionId partitionId, string segmentId)
    {
        var validated = ValidateSegmentId(segmentId);
        return new ObjectKey(_tenantId, "segments", string.Create(CultureInfo.InvariantCulture, $"p-{partitionId.Value}/{validated}{ManifestSuffix}"));
    }

    /// <inheritdoc />
    public async ValueTask<long> AppendAsync(
        PartitionId partitionId,
        string segmentId,
        ReadOnlyMemory<byte> recordBytes,
        CancellationToken ct = default)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        var validatedId = ValidateSegmentId(segmentId);
        ct.ThrowIfCancellationRequested();

        var key = (partitionId.Value, validatedId);
        var gate = GetSegmentLock(partitionId, validatedId);

        await gate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
            EnsureDirectoryChainHasNoReparsePoint(_stagingDirectory);
            Directory.CreateDirectory(_stagingDirectory);

            var createdState = false;
            if (!_stagingStates.TryGetValue(key, out var state))
            {
                state = new StagingSegmentState(GetStagingFilePath(partitionId, validatedId));
                _stagingStates[key] = state;
                createdState = true;
            }

            long offset = 0;
            var openedFile = false;
            try
            {
                using var fs = new FileStream(
                    state.TempFilePath,
                    FileMode.OpenOrCreate,
                    FileAccess.ReadWrite,
                    FileShare.None,
                    CopyBufferBytes,
                    FileOptions.Asynchronous);
                openedFile = true;

                offset = fs.Length;
                if (offset > _maxSegmentBytes || recordBytes.Length > _maxSegmentBytes - offset)
                {
                    throw new ObjectStoreException(
                        ObjectStoreErrorKind.SizeLimitExceeded,
                        $"Staging segment '{validatedId}' would exceed MaxSegmentBytes ({_maxSegmentBytes}).");
                }

                fs.Seek(offset, SeekOrigin.Begin);
                if (!recordBytes.IsEmpty)
                {
                    await fs.WriteAsync(recordBytes, ct).ConfigureAwait(false);
                }

                await fs.FlushAsync(ct).ConfigureAwait(false);
                state.AppendCount++;
                return offset;
            }
            catch
            {
                if (createdState)
                {
                    _stagingStates.TryRemove(key, out _);
                    TryDeleteFileQuietly(state.TempFilePath);
                }
                else if (openedFile)
                {
                    // Roll back partial bytes written before exception/cancellation.
                    try
                    {
                        using var rollback = new FileStream(
                            state.TempFilePath,
                            FileMode.Open,
                            FileAccess.Write,
                            FileShare.None);
                        if (rollback.Length > offset)
                        {
                            rollback.SetLength(offset);
                            rollback.Flush(flushToDisk: true);
                        }
                    }
                    catch (IOException)
                    {
                        // Best-effort staging rollback.
                    }
                }

                throw;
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
        var validatedId = ValidateSegmentId(segmentId);
        ct.ThrowIfCancellationRequested();

        var key = (partitionId.Value, validatedId);
        var gate = GetSegmentLock(partitionId, validatedId);

        await gate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
            if (!_stagingStates.TryGetValue(key, out var state))
            {
                throw new ObjectStoreException(
                    ObjectStoreErrorKind.NotFound,
                    $"Staging segment '{validatedId}' in partition {partitionId} does not exist.");
            }

            if (!File.Exists(state.TempFilePath))
            {
                _stagingStates.TryRemove(key, out _);
                throw new ObjectStoreException(
                    ObjectStoreErrorKind.NotFound,
                    $"Staging file for segment '{validatedId}' in partition {partitionId} was not found.");
            }

            try
            {
                long totalBytes;
                string sha256Hex;
                using (var hashStream = new FileStream(
                    state.TempFilePath,
                    FileMode.Open,
                    FileAccess.ReadWrite,
                    FileShare.None,
                    CopyBufferBytes,
                    FileOptions.Asynchronous | FileOptions.SequentialScan))
                {
                    hashStream.Flush(flushToDisk: true);
                    totalBytes = hashStream.Length;
                    hashStream.Seek(0, SeekOrigin.Begin);
                    sha256Hex = await ComputeSha256HexAsync(hashStream, ct).ConfigureAwait(false);
                }

                var segmentObjectKey = GetSegmentObjectKey(partitionId, validatedId);
                var supportsConditionalCreate = _objectStore.Capabilities.HasFlag(ObjectStoreCapabilities.ConditionalCreate);
                var skipUpload = false;

                if (!supportsConditionalCreate)
                {
                    // WP06-12: Capability-aware fallback when backend does not support atomic ConditionalCreate.
                    var existingHead = await _objectStore.HeadAsync(segmentObjectKey, ct).ConfigureAwait(false);
                    if (existingHead is not null)
                    {
                        if (existingHead.SizeBytes != totalBytes ||
                            (!string.IsNullOrEmpty(existingHead.Sha256Hex) &&
                             !FixedTimeEqualsAscii(existingHead.Sha256Hex.ToLowerInvariant(), sha256Hex)))
                        {
                            throw new ObjectStoreException(
                                ObjectStoreErrorKind.AlreadyExists,
                                $"Sealed segment '{validatedId}' already exists in store '{StoreId}' with different content.");
                        }

                        skipUpload = true;
                    }
                }

                if (!skipUpload)
                {
                    ObjectWriteReceipt receipt;
                    using (var uploadStream = new FileStream(
                        state.TempFilePath,
                        FileMode.Open,
                        FileAccess.Read,
                        FileShare.Read,
                        CopyBufferBytes,
                        FileOptions.Asynchronous | FileOptions.SequentialScan))
                    {
                        receipt = await _objectStore.PutAsync(
                            segmentObjectKey,
                            uploadStream,
                            new ObjectWriteOptions(
                                conditionalCreate: supportsConditionalCreate,
                                contentType: "application/octet-stream",
                                expectedSha256: sha256Hex,
                                maxBytes: _maxSegmentBytes),
                            ct).ConfigureAwait(false);
                    }

                    if (!receipt.CreatedNew)
                    {
                        if (receipt.SizeBytes != totalBytes ||
                            (!string.IsNullOrEmpty(receipt.Sha256Hex) &&
                             !FixedTimeEqualsAscii(receipt.Sha256Hex.ToLowerInvariant(), sha256Hex)))
                        {
                            throw new ObjectStoreException(
                                ObjectStoreErrorKind.AlreadyExists,
                                $"Sealed segment '{validatedId}' already exists in store '{StoreId}' with different content.");
                        }
                    }
                }

                var head = await _objectStore.HeadAsync(segmentObjectKey, ct).ConfigureAwait(false);
                if (head is null || head.SizeBytes != totalBytes)
                {
                    throw new InvalidDataException(
                        $"Post-upload HeadAsync verification failed for sealed segment '{validatedId}' in store '{StoreId}'.");
                }

                if (!string.IsNullOrEmpty(head.Sha256Hex) &&
                    !FixedTimeEqualsAscii(head.Sha256Hex.ToLowerInvariant(), sha256Hex))
                {
                    throw new ObjectStoreException(
                        ObjectStoreErrorKind.ChecksumMismatch,
                        $"HeadAsync SHA-256 mismatch for sealed segment '{validatedId}'.");
                }

                var appendCount = state.AppendCount;
                _stagingStates.TryRemove(key, out _);
                TryDeleteFileQuietly(state.TempFilePath);

                return new SegmentManifest(
                    validatedId,
                    partitionId,
                    ColdSegmentFormat.CurrentFormatVersion,
                    appendCount,
                    totalBytes,
                    sha256Hex,
                    Generation: 1,
                    SealedAtUtc: _timeProvider.GetUtcNow());
            }
            catch (ObjectStoreException ex) when (ex.ErrorKind is
                ObjectStoreErrorKind.AlreadyExists or
                ObjectStoreErrorKind.ChecksumMismatch or
                ObjectStoreErrorKind.SizeLimitExceeded or
                ObjectStoreErrorKind.PathViolation)
            {
                // WP06-09: Clean up local staging temp file and state on terminal failure.
                _stagingStates.TryRemove(key, out _);
                TryDeleteFileQuietly(state.TempFilePath);
                throw;
            }
            catch (Exception ex) when (ex is InvalidDataException or OperationCanceledException)
            {
                _stagingStates.TryRemove(key, out _);
                TryDeleteFileQuietly(state.TempFilePath);
                throw;
            }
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
                $"Requested range [offset={offset}, length={length}] exceeds manifest TotalBytes ({manifest.TotalBytes}).");
        }

        if (length == 0)
        {
            return ReadOnlyMemory<byte>.Empty;
        }

        var segmentKey = GetSegmentObjectKey(manifest.PartitionId, manifest.SegmentId);
        await using var stream = await _objectStore.GetRangeAsync(segmentKey, offset, length, ct).ConfigureAwait(false);

        var buffer = new byte[length];
        var totalRead = 0;
        while (totalRead < length)
        {
            var read = await stream.ReadAsync(buffer.AsMemory(totalRead, length - totalRead), ct).ConfigureAwait(false);
            if (read == 0)
            {
                throw new InvalidDataException(
                    $"Unexpected EOF reading segment '{manifest.SegmentId}' range [offset={offset}, length={length}]: read {totalRead} bytes.");
            }

            totalRead += read;
        }

        return buffer;
    }

    /// <inheritdoc />
    public async ValueTask PublishManifestAsync(SegmentManifest manifest, CancellationToken ct = default)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        ArgumentNullException.ThrowIfNull(manifest);
        var validatedId = ValidateSegmentId(manifest.SegmentId);
        if (string.IsNullOrWhiteSpace(manifest.Sha256Hex))
        {
            throw new ArgumentException("SegmentManifest.Sha256Hex must not be empty.", nameof(manifest));
        }

        var expectedSha = manifest.Sha256Hex.Trim().ToLowerInvariant();

        // Verify the sealed segment object exists and matches manifest metadata before publishing!
        var segmentKey = GetSegmentObjectKey(manifest.PartitionId, validatedId);
        var head = await _objectStore.HeadAsync(segmentKey, ct).ConfigureAwait(false);
        if (head is null)
        {
            throw new ObjectStoreException(
                ObjectStoreErrorKind.NotFound,
                $"Cannot publish manifest for '{validatedId}': sealed segment object does not exist in '{StoreId}'.");
        }

        if (head.SizeBytes != manifest.TotalBytes)
        {
            throw new InvalidDataException(
                $"Cannot publish manifest for '{validatedId}': object size ({head.SizeBytes}) != manifest TotalBytes ({manifest.TotalBytes}).");
        }

        if (!string.IsNullOrEmpty(head.Sha256Hex) &&
            !FixedTimeEqualsAscii(head.Sha256Hex.ToLowerInvariant(), expectedSha))
        {
            throw new ObjectStoreException(
                ObjectStoreErrorKind.ChecksumMismatch,
                $"Cannot publish manifest for '{validatedId}': SHA-256 mismatch with sealed segment object.");
        }

        var manifestKey = GetManifestObjectKey(manifest.PartitionId, validatedId);
        var manifestBytes = JsonSerializer.SerializeToUtf8Bytes(manifest, JsonOptions);
        using (var ms = new MemoryStream(manifestBytes, writable: false))
        {
            await _objectStore.PutAsync(
                manifestKey,
                ms,
                new ObjectWriteOptions(conditionalCreate: false, contentType: "application/json"),
                ct).ConfigureAwait(false);
        }

        // WP06-02: When the backing store supports prefix listing (LocalFileSystemObjectStore, S3ObjectStore, etc.),
        // individual immutable per-segment manifests are discovered directly via prefix listing with ZERO shared mutable
        // manifest-catalog.json and ZERO multi-worker lost updates!
        if (_objectStore is IObjectStorePrefixLister)
        {
            return;
        }

        var partLock = GetPartitionLock(manifest.PartitionId);
        await partLock.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            var catalog = await ReadPartitionCatalogAsync(manifest.PartitionId, ct).ConfigureAwait(false);
            catalog[validatedId] = manifest;
            await WritePartitionCatalogAsync(manifest.PartitionId, catalog, ct).ConfigureAwait(false);
        }
        finally
        {
            partLock.Release();
        }
    }

    /// <inheritdoc />
    public async ValueTask<IReadOnlyList<SegmentManifest>> RecoverManifestsAsync(
        PartitionId partitionId,
        CancellationToken ct = default)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        ct.ThrowIfCancellationRequested();

        List<string> candidateSegmentIds;
        if (_objectStore is IObjectStorePrefixLister prefixLister)
        {
            // WP06-02: Discover per-segment manifests via prefix listing (propagating transient errors!).
            var prefix = string.Create(CultureInfo.InvariantCulture, $"p-{partitionId.Value}/");
            var keys = await prefixLister
                .ListByPrefixAsync(_tenantId, "segments", prefix, limit: int.MaxValue, ct: ct)
                .ConfigureAwait(false);

            var unique = new HashSet<string>(StringComparer.Ordinal);
            foreach (var key in keys)
            {
                if (!key.Key.StartsWith(prefix, StringComparison.Ordinal) ||
                    !key.Key.EndsWith(ManifestSuffix, StringComparison.Ordinal))
                {
                    continue;
                }

                var segNameLen = key.Key.Length - prefix.Length - ManifestSuffix.Length;
                if (segNameLen <= 0)
                {
                    continue;
                }

                var segName = key.Key.Substring(prefix.Length, segNameLen);
                if (segName.Contains('/', StringComparison.Ordinal))
                {
                    continue;
                }

                if (ValidSegmentIdRegex().IsMatch(segName) &&
                    !segName.Contains("..", StringComparison.Ordinal) &&
                    !segName.EndsWith('.') &&
                    !ObjectKey.IsWindowsReservedSegment(segName))
                {
                    unique.Add(segName);
                }
            }

            candidateSegmentIds = unique.OrderBy(static s => s, StringComparer.Ordinal).ToList();
        }
        else
        {
            var catalog = await ReadPartitionCatalogAsync(partitionId, ct).ConfigureAwait(false);
            candidateSegmentIds = catalog.Keys.OrderBy(static k => k, StringComparer.Ordinal).ToList();
        }

        if (candidateSegmentIds.Count == 0)
        {
            return [];
        }

        var verified = new List<SegmentManifest>(candidateSegmentIds.Count);
        foreach (var segmentId in candidateSegmentIds)
        {
            ct.ThrowIfCancellationRequested();
            var manifestKey = GetManifestObjectKey(partitionId, segmentId);
            var manifestHead = await _objectStore.HeadAsync(manifestKey, ct).ConfigureAwait(false);
            if (manifestHead is null)
            {
                continue;
            }

            SegmentManifest? manifest;
            try
            {
                await using var msStream = await _objectStore.GetRangeAsync(manifestKey, 0, null, ct).ConfigureAwait(false);
                manifest = await JsonSerializer.DeserializeAsync<SegmentManifest>(msStream, JsonOptions, ct).ConfigureAwait(false);
            }
            catch (JsonException)
            {
                // Corrupt single manifest JSON must not prevent recovering other healthy segments.
                continue;
            }
            catch (ObjectStoreException ex) when (ex.ErrorKind == ObjectStoreErrorKind.NotFound)
            {
                // Concurrently deleted manifest; skip cleanly. Non-NotFound transient errors propagate!
                continue;
            }

            // WP06-10: Null-safe Sha256Hex and field validation prevents NullReferenceException on malformed manifests.
            if (manifest is null ||
                manifest.PartitionId != partitionId ||
                !string.Equals(manifest.SegmentId, segmentId, StringComparison.Ordinal) ||
                string.IsNullOrWhiteSpace(manifest.Sha256Hex) ||
                manifest.TotalBytes < 0)
            {
                continue;
            }

            var segmentKey = GetSegmentObjectKey(partitionId, segmentId);
            var segHead = await _objectStore.HeadAsync(segmentKey, ct).ConfigureAwait(false);
            if (segHead is null || segHead.SizeBytes != manifest.TotalBytes)
            {
                continue;
            }

            // Stream-verify cryptographic SHA-256 of the sealed segment object before confirming recovery!
            try
            {
                await using var segStream = await _objectStore.GetRangeAsync(segmentKey, 0, null, ct).ConfigureAwait(false);
                var actualSha = await ComputeSha256HexAsync(segStream, ct).ConfigureAwait(false);
                if (!FixedTimeEqualsAscii(actualSha, manifest.Sha256Hex.Trim().ToLowerInvariant()))
                {
                    continue;
                }
            }
            catch (ObjectStoreException ex) when (ex.ErrorKind == ObjectStoreErrorKind.NotFound)
            {
                continue;
            }

            verified.Add(manifest);
        }

        return verified;
    }

    /// <inheritdoc />
    public async ValueTask<bool> DeleteSealedSegmentAsync(
        SegmentManifest manifest,
        CancellationToken ct = default)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        ArgumentNullException.ThrowIfNull(manifest);
        var validatedId = ValidateSegmentId(manifest.SegmentId);

        var segmentKey = GetSegmentObjectKey(manifest.PartitionId, validatedId);
        var manifestKey = GetManifestObjectKey(manifest.PartitionId, validatedId);

        // Delete manifest BEFORE sealed segment so a mid-delete crash never leaves a dangling manifest.
        var deletedManifest = await _objectStore.DeleteAsync(manifestKey, ct).ConfigureAwait(false);
        var deletedSeg = await _objectStore.DeleteAsync(segmentKey, ct).ConfigureAwait(false);

        if (_objectStore is not IObjectStorePrefixLister)
        {
            var partLock = GetPartitionLock(manifest.PartitionId);
            await partLock.WaitAsync(ct).ConfigureAwait(false);
            try
            {
                var catalog = await ReadPartitionCatalogAsync(manifest.PartitionId, ct).ConfigureAwait(false);
                if (catalog.Remove(validatedId))
                {
                    await WritePartitionCatalogAsync(manifest.PartitionId, catalog, ct).ConfigureAwait(false);
                }
            }
            finally
            {
                partLock.Release();
            }
        }

        var gate = GetSegmentLock(manifest.PartitionId, validatedId);
        await gate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            if (_stagingStates.TryRemove((manifest.PartitionId.Value, validatedId), out var state))
            {
                TryDeleteFileQuietly(state.TempFilePath);
            }
        }
        finally
        {
            gate.Release();
        }

        return deletedSeg || deletedManifest;
    }

    /// <inheritdoc />
    public void Dispose()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
        {
            return;
        }

        foreach (var state in _stagingStates.Values)
        {
            TryDeleteFileQuietly(state.TempFilePath);
        }

        _stagingStates.Clear();

        foreach (var gate in _segmentLocks)
        {
            gate.Dispose();
        }

        foreach (var gate in _partitionCatalogLocks)
        {
            gate.Dispose();
        }

        if (_ownsStagingDirectory)
        {
            try
            {
                if (Directory.Exists(_stagingDirectory))
                {
                    Directory.Delete(_stagingDirectory, recursive: true);
                }
            }
            catch (IOException)
            {
                // Best-effort temp cleanup.
            }
        }
    }

    private SemaphoreSlim GetSegmentLock(PartitionId partitionId, string segmentId)
    {
        unchecked
        {
            var hash = 2166136261u;
            hash = (hash ^ (uint)partitionId.Value) * 16777619u;
            for (var i = 0; i < segmentId.Length; i++)
            {
                hash = (hash ^ segmentId[i]) * 16777619u;
            }

            return _segmentLocks[(int)(hash % (uint)_segmentLocks.Length)];
        }
    }

    private SemaphoreSlim GetPartitionLock(PartitionId partitionId) =>
        _partitionCatalogLocks[(int)((uint)partitionId.Value % (uint)_partitionCatalogLocks.Length)];

    private static SemaphoreSlim[] CreateLockPool(int count)
    {
        var pool = new SemaphoreSlim[count];
        for (var i = 0; i < count; i++)
        {
            pool[i] = new SemaphoreSlim(1, 1);
        }

        return pool;
    }

    private ObjectKey GetCatalogObjectKey(PartitionId partitionId) =>
        new(_tenantId, "segments", string.Create(CultureInfo.InvariantCulture, $"p-{partitionId.Value}/manifest-catalog.json"));

    private async ValueTask<Dictionary<string, SegmentManifest>> ReadPartitionCatalogAsync(
        PartitionId partitionId,
        CancellationToken ct)
    {
        var catalogKey = GetCatalogObjectKey(partitionId);
        // WP06-02: Propagate transient/auth/corrupt errors so a transient outage NEVER wipes the catalog!
        var head = await _objectStore.HeadAsync(catalogKey, ct).ConfigureAwait(false);
        if (head is null)
        {
            return new Dictionary<string, SegmentManifest>(StringComparer.Ordinal);
        }

        try
        {
            await using var stream = await _objectStore.GetRangeAsync(catalogKey, 0, null, ct).ConfigureAwait(false);
            var parsed = await JsonSerializer.DeserializeAsync<Dictionary<string, SegmentManifest>>(stream, JsonOptions, ct)
                .ConfigureAwait(false);
            return parsed is null
                ? new Dictionary<string, SegmentManifest>(StringComparer.Ordinal)
                : new Dictionary<string, SegmentManifest>(parsed, StringComparer.Ordinal);
        }
        catch (ObjectStoreException ex) when (ex.ErrorKind == ObjectStoreErrorKind.NotFound)
        {
            return new Dictionary<string, SegmentManifest>(StringComparer.Ordinal);
        }
    }

    private async ValueTask WritePartitionCatalogAsync(
        PartitionId partitionId,
        Dictionary<string, SegmentManifest> catalog,
        CancellationToken ct)
    {
        var catalogKey = GetCatalogObjectKey(partitionId);
        var bytes = JsonSerializer.SerializeToUtf8Bytes(catalog, JsonOptions);
        using var ms = new MemoryStream(bytes, writable: false);
        await _objectStore.PutAsync(
            catalogKey,
            ms,
            new ObjectWriteOptions(conditionalCreate: false, contentType: "application/json"),
            ct).ConfigureAwait(false);
    }

    private string GetStagingFilePath(PartitionId partitionId, string validatedSegmentId) =>
        Path.Combine(_stagingDirectory, string.Create(CultureInfo.InvariantCulture, $"p-{partitionId.Value}-{validatedSegmentId}-{Guid.NewGuid():N}.seg.tmp"));

    private static void EnsureDirectoryChainHasNoReparsePoint(string fullDirectoryPath)
    {
        // Check target directory and existing ancestor segments up to filesystem root.
        var current = fullDirectoryPath;
        while (!string.IsNullOrEmpty(current))
        {
            if (Directory.Exists(current) || File.Exists(current))
            {
                var attrs = File.GetAttributes(current);
                if ((attrs & FileAttributes.ReparsePoint) != 0)
                {
                    throw new ObjectStoreException(
                        ObjectStoreErrorKind.PathViolation,
                        $"Staging directory path '{fullDirectoryPath}' traverses a symlink or reparse point at '{current}'.");
                }
            }

            var parent = Path.GetDirectoryName(current);
            if (string.IsNullOrEmpty(parent) || string.Equals(parent, current, StringComparison.Ordinal))
            {
                break;
            }

            current = parent;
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
                $"SegmentId '{segmentId}' contains forbidden characters, traversal sequence, or reserved device name.");
        }

        return trimmed;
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
            // Best-effort staging cleanup.
        }
    }

    [GeneratedRegex("^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$", RegexOptions.CultureInvariant)]
    private static partial Regex ValidSegmentIdRegex();

    private sealed class StagingSegmentState(string tempFilePath)
    {
        public string TempFilePath { get; } = tempFilePath;
        public long AppendCount { get; set; }
    }
}
