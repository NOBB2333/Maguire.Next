using System.Buffers;
using System.Buffers.Binary;
using System.IO.Compression;
using System.IO.Hashing;
using System.Security.Cryptography;
using Crawler.Abstractions.Frontier;
using Crawler.Abstractions.Identifiers;
using Crawler.Abstractions.Ports;

namespace Crawler.Frontier.ColdStorage;

/// <summary>
/// Options controlling immutable L3 cold segment creation via <see cref="ColdSegmentWriter"/>.
/// </summary>
public sealed class ColdSegmentWriterOptions
{
    /// <summary>Gets or sets the target uncompressed page flush threshold in bytes (64 KiB – 1 MiB; default 256 KiB).</summary>
    public int PageSizeBytes { get; init; } = ColdSegmentFormat.DefaultPageSizeBytes;

    /// <summary>Gets or sets the requested page compression codec (Brotli automatically falls back to None on high-entropy pages).</summary>
    public ColdSegmentCodec Codec { get; init; } = ColdSegmentCodec.Brotli;

    /// <summary>Gets or sets the maximum permitted single uncompressed page size in bytes (default 16 MiB).</summary>
    public int MaxUncompressedPageBytes { get; init; } = ColdSegmentFormat.DefaultMaxUncompressedPageBytes;

    /// <summary>Gets or sets whether an immutable <see cref="BinaryFuseFilter"/> is written into the segment's cold filter section.</summary>
    public bool IncludeColdFilter { get; init; } = true;

    /// <summary>Gets or sets the fingerprint width for the embedded <see cref="BinaryFuseFilter"/> (8 or 16; default 16).</summary>
    public int ColdFilterBitsPerFingerprint { get; init; } = 16;

    /// <summary>Gets or sets the clock provider used for segment creation epochs.</summary>
    public TimeProvider TimeProvider { get; init; } = TimeProvider.System;

    /// <summary>Validates all configured options.</summary>
    public void Validate()
    {
        if (PageSizeBytes < ColdSegmentFormat.MinPageSizeBytes || PageSizeBytes > ColdSegmentFormat.MaxPageSizeBytes)
        {
            throw new ArgumentOutOfRangeException(
                nameof(PageSizeBytes),
                PageSizeBytes,
                $"PageSizeBytes must be in [{ColdSegmentFormat.MinPageSizeBytes}, {ColdSegmentFormat.MaxPageSizeBytes}].");
        }

        if (!Enum.IsDefined(Codec))
        {
            throw new ArgumentOutOfRangeException(nameof(Codec), Codec, "Unknown ColdSegmentCodec.");
        }

        if (MaxUncompressedPageBytes < PageSizeBytes)
        {
            throw new ArgumentOutOfRangeException(
                nameof(MaxUncompressedPageBytes),
                MaxUncompressedPageBytes,
                "MaxUncompressedPageBytes must be >= PageSizeBytes.");
        }

        if (ColdFilterBitsPerFingerprint is not (8 or 16))
        {
            throw new ArgumentOutOfRangeException(
                nameof(ColdFilterBitsPerFingerprint),
                ColdFilterBitsPerFingerprint,
                "ColdFilterBitsPerFingerprint must be 8 or 16.");
        }

        ArgumentNullException.ThrowIfNull(TimeProvider);
    }
}

/// <summary>
/// Streaming builder writing portable little-endian immutable L3 cold segments (<c>Header -> Pages -> SparsePageIndex
/// -> OptionalColdFilter -> Footer(80B)</c>) into any <see cref="ISegmentStore"/> (TECHNICAL-SPEC.md §7.1, §7.4).
/// Automatically falls back to raw uncompressed storage on high-entropy pages where Brotli does not shrink the payload.
/// </summary>
public sealed class ColdSegmentWriter : IDisposable
{
    private readonly ISegmentStore _segmentStore;
    private readonly PartitionId _partitionId;
    private readonly string _segmentId;
    private readonly string _schemaHash;
    private readonly TaskStorageLayout _layout;
    private readonly byte[] _headerMetadata;
    private readonly ColdSegmentWriterOptions _options;

    private readonly IncrementalHash _internalHasher = IncrementalHash.CreateHash(HashAlgorithmName.SHA256);
    private readonly List<ColdSegmentPageIndexEntry> _pageIndex = [];
    private readonly List<ulong> _filterKeys = [];
    private readonly List<uint> _pendingRecordOffsets = [0];
    private readonly ArrayBufferWriter<byte> _pendingSlab = new(64 * 1024);

    private long _writtenBytes;
    private long _recordCount;
    private long _recordsWithFilterKeyCount;
    private long _currentPageFirstOrdinal;
    private bool _headerWritten;
    private bool _sealed;
    private bool _disposed;

    /// <summary>
    /// Initializes a new <see cref="ColdSegmentWriter"/> targeting <paramref name="segmentStore"/>.
    /// </summary>
    public ColdSegmentWriter(
        ISegmentStore segmentStore,
        PartitionId partitionId,
        string segmentId,
        TaskStorageLayout layout,
        string schemaHash = "",
        ReadOnlyMemory<byte> headerMetadata = default,
        ColdSegmentWriterOptions? options = null)
    {
        ArgumentNullException.ThrowIfNull(segmentStore);
        ArgumentException.ThrowIfNullOrWhiteSpace(segmentId);

        _options = options ?? new ColdSegmentWriterOptions();
        _options.Validate();

        _segmentStore = segmentStore;
        _partitionId = partitionId;
        _segmentId = segmentId.Trim();
        _schemaHash = schemaHash ?? string.Empty;
        _layout = layout;
        _headerMetadata = headerMetadata.IsEmpty ? [] : headerMetadata.ToArray();
    }

    /// <summary>Gets the number of logical records appended so far.</summary>
    public long RecordCount => _recordCount;

    /// <summary>Gets the number of sealed pages written using Brotli compression.</summary>
    public int PagesCompressedCount { get; private set; }

    /// <summary>Gets the number of sealed pages stored raw (either requested <see cref="ColdSegmentCodec.None"/> or auto-fallback on high-entropy data).</summary>
    public int PagesRawStoredCount { get; private set; }

    /// <summary>Gets the number of pages that requested Brotli but automatically fell back to <see cref="ColdSegmentCodec.None"/> because compressed output was not smaller.</summary>
    public int PagesRawFallbackCount { get; private set; }

    /// <summary>Gets the total uncompressed record slab + offset-table bytes written across all flushed pages.</summary>
    public long TotalUncompressedPageBytes { get; private set; }

    /// <summary>Gets the total stored page payload bytes written across all flushed pages.</summary>
    public long TotalCompressedPageBytes { get; private set; }

    /// <summary>
    /// Gets a value indicating whether the optional cold filter was safely omitted during sealing (e.g., mixed records
    /// lacking filter keys, build failure, or filter size cap exceeded per §6.2.4, WP06-05).
    /// </summary>
    public bool ColdFilterFallbackOccurred { get; private set; }

    /// <summary>
    /// Appends a single variable-length record payload and optional canonical filter hash into the current page,
    /// flushing a verified page whenever the configured <see cref="ColdSegmentWriterOptions.PageSizeBytes"/> threshold is reached.
    /// </summary>
    public async ValueTask<long> AppendRecordAsync(
        ReadOnlyMemory<byte> recordPayload,
        ulong? canonicalFilterKey64 = null,
        CancellationToken ct = default)
    {
        ThrowIfDisposedOrSealed();
        await EnsureHeaderWrittenAsync(ct).ConfigureAwait(false);

        var pendingRecordCount = _pendingRecordOffsets.Count - 1;
        var nextProjectedPageBytes = checked(
            4L +
            ((long)(pendingRecordCount + 2) * sizeof(uint)) +
            _pendingSlab.WrittenCount +
            recordPayload.Length);

        if (pendingRecordCount > 0 && nextProjectedPageBytes > _options.PageSizeBytes)
        {
            await FlushPendingPageAsync(ct).ConfigureAwait(false);
        }

        // Single record alone must still fit within MaxUncompressedPageBytes so 32-bit page offsets can NEVER overflow.
        var afterSingleBytes = checked(
            4L +
            ((long)(_pendingRecordOffsets.Count + 1) * sizeof(uint)) +
            _pendingSlab.WrittenCount +
            recordPayload.Length);
        if (afterSingleBytes > _options.MaxUncompressedPageBytes)
        {
            throw new InvalidOperationException(
                $"Record payload ({recordPayload.Length} bytes) exceeds MaxUncompressedPageBytes ({_options.MaxUncompressedPageBytes}).");
        }

        var ordinal = _recordCount;
        if (!recordPayload.IsEmpty)
        {
            var dest = _pendingSlab.GetSpan(recordPayload.Length);
            recordPayload.Span.CopyTo(dest);
            _pendingSlab.Advance(recordPayload.Length);
        }

        _pendingRecordOffsets.Add(checked((uint)_pendingSlab.WrittenCount));
        _recordCount++;

        if (_options.IncludeColdFilter && canonicalFilterKey64.HasValue)
        {
            _filterKeys.Add(canonicalFilterKey64.Value);
            _recordsWithFilterKeyCount++;
        }

        if (_pendingSlab.WrittenCount + ((_pendingRecordOffsets.Count) * sizeof(uint)) + 4 >= _options.PageSizeBytes)
        {
            await FlushPendingPageAsync(ct).ConfigureAwait(false);
        }

        return ordinal;
    }

    /// <summary>
    /// Records an explicit filter hash key (used e.g. for metadata-only <see cref="TaskStorageLayout.RangeBlock"/> segments
    /// whose ordinals are generated deterministically without per-ordinal page payloads).
    /// </summary>
    public void AddColdFilterKey(ulong canonicalFilterKey64)
    {
        ThrowIfDisposedOrSealed();
        if (_options.IncludeColdFilter)
        {
            _filterKeys.Add(canonicalFilterKey64);
        }
    }

    /// <summary>
    /// Flushes any buffered page, writes the sparse page index, optional <see cref="BinaryFuseFilter"/>, and fixed 80-byte
    /// SHA-256 footer, then seals and optionally publishes the immutable segment in <see cref="ISegmentStore"/>.
    /// </summary>
    /// <param name="logicalRecordCountOverride">
    /// Optional explicit logical record count (used by <see cref="TaskStorageLayout.RangeBlock"/> where 0 data pages represent N deterministic ordinals).
    /// </param>
    /// <param name="publishManifest">When <see langword="true"/>, calls <see cref="ISegmentStore.PublishManifestAsync"/> after sealing.</param>
    /// <param name="prebuiltColdFilter">
    /// Optional verified immutable <see cref="BinaryFuseFilter"/> copied verbatim (e.g., during zero-tombstone segment migration).
    /// </param>
    /// <param name="ct">Cancellation token.</param>
    public async ValueTask<SegmentManifest> CompleteAndSealAsync(
        long? logicalRecordCountOverride = null,
        bool publishManifest = true,
        BinaryFuseFilter? prebuiltColdFilter = null,
        CancellationToken ct = default)
    {
        ThrowIfDisposedOrSealed();
        await EnsureHeaderWrittenAsync(ct).ConfigureAwait(false);

        if (_pendingRecordOffsets.Count > 1)
        {
            await FlushPendingPageAsync(ct).ConfigureAwait(false);
        }

        var effectiveRecordCount = logicalRecordCountOverride ?? _recordCount;
        if (logicalRecordCountOverride.HasValue)
        {
            if (logicalRecordCountOverride.Value < 0)
            {
                throw new ArgumentOutOfRangeException(nameof(logicalRecordCountOverride));
            }

            if (_pageIndex.Count > 0 && logicalRecordCountOverride.Value != _recordCount)
            {
                throw new InvalidOperationException(
                    $"LogicalRecordCountOverride ({logicalRecordCountOverride.Value}) does not match paged record count ({_recordCount}).");
            }
        }

        // 1. Write SparsePageIndex.
        var pageIndexOffset = _writtenBytes;
        var pageIndexBytes = SerializePageIndex(_pageIndex);
        await WriteSegmentChunkAsync(pageIndexBytes, ct).ConfigureAwait(false);

        // 2. Write OptionalColdFilter (WP06-05: NEVER emit a partial filter; safely omit on build failure or size cap!).
        long filterOffset = 0;
        int filterLen = 0;
        byte[]? serializedFilter = null;

        if (prebuiltColdFilter is not null)
        {
            if (prebuiltColdFilter.ArrayLength <= BinaryFuseFilter.MaxAllowedArrayLength)
            {
                var prebuiltBytes = prebuiltColdFilter.Serialize();
                if (prebuiltBytes.Length <= ColdSegmentFormat.MaxColdFilterBytes)
                {
                    serializedFilter = prebuiltBytes;
                }
                else
                {
                    ColdFilterFallbackOccurred = true;
                }
            }
            else
            {
                ColdFilterFallbackOccurred = true;
            }
        }
        else if (_options.IncludeColdFilter && effectiveRecordCount > 0)
        {
            // Every single record in the segment MUST have supplied a canonical filter key; NEVER emit a partial filter!
            var hasCompleteKeys = _pageIndex.Count > 0
                ? _recordsWithFilterKeyCount == _recordCount && _filterKeys.Count == _recordCount
                : _filterKeys.Count == effectiveRecordCount;

            if (!hasCompleteKeys)
            {
                if (_filterKeys.Count > 0)
                {
                    ColdFilterFallbackOccurred = true;
                }
            }
            else
            {
                try
                {
                    var filter = BinaryFuseFilter.Build(
                        System.Runtime.InteropServices.CollectionsMarshal.AsSpan(_filterKeys),
                        _options.ColdFilterBitsPerFingerprint);
                    if (filter.ArrayLength <= BinaryFuseFilter.MaxAllowedArrayLength)
                    {
                        var candidateBytes = filter.Serialize();
                        if (candidateBytes.Length <= ColdSegmentFormat.MaxColdFilterBytes)
                        {
                            serializedFilter = candidateBytes;
                        }
                        else
                        {
                            ColdFilterFallbackOccurred = true;
                        }
                    }
                    else
                    {
                        ColdFilterFallbackOccurred = true;
                    }
                }
                catch (Exception ex) when (ex is InvalidOperationException or OverflowException or OutOfMemoryException)
                {
                    // Safe fallback per §6.2.4 & §15.7: omit optional cold filter so readers fall back to exact lookup!
                    ColdFilterFallbackOccurred = true;
                }
            }
        }

        if (serializedFilter is not null)
        {
            filterOffset = _writtenBytes;
            filterLen = serializedFilter.Length;
            await WriteSegmentChunkAsync(serializedFilter, ct).ConfigureAwait(false);
        }

        // 3. Build and write fixed 80-byte Footer.
        var totalBytes = checked(_writtenBytes + ColdSegmentFormat.FooterBytes);
        var footer = new byte[ColdSegmentFormat.FooterBytes];
        var footerSpan = footer.AsSpan();

        BinaryPrimitives.WriteInt64LittleEndian(footerSpan.Slice(0, 8), pageIndexOffset);
        BinaryPrimitives.WriteInt32LittleEndian(footerSpan.Slice(8, 4), pageIndexBytes.Length);
        BinaryPrimitives.WriteInt64LittleEndian(footerSpan.Slice(12, 8), filterOffset);
        BinaryPrimitives.WriteInt32LittleEndian(footerSpan.Slice(20, 4), filterLen);
        BinaryPrimitives.WriteInt64LittleEndian(footerSpan.Slice(24, 8), effectiveRecordCount);
        BinaryPrimitives.WriteInt64LittleEndian(footerSpan.Slice(32, 8), totalBytes);

        // Hash the first 40 bytes of the footer along with all preceding segment bytes.
        _internalHasher.AppendData(footer, 0, ColdSegmentFormat.FooterSha256Offset);
        var internalSha = _internalHasher.GetHashAndReset();
        internalSha.CopyTo(footerSpan.Slice(ColdSegmentFormat.FooterSha256Offset, 32));
        ColdSegmentFormat.FooterMagic.CopyTo(footerSpan.Slice(72, 8));

        var footerOffset = await _segmentStore.AppendAsync(_partitionId, _segmentId, footer, ct).ConfigureAwait(false);
        if (footerOffset != _writtenBytes)
        {
            throw new InvalidOperationException(
                $"Segment store offset drift detected: expected {_writtenBytes}, got {footerOffset}.");
        }

        _writtenBytes = totalBytes;
        _sealed = true;

        var rawManifest = await _segmentStore.SealAsync(_partitionId, _segmentId, ct).ConfigureAwait(false);
        if (rawManifest.TotalBytes != totalBytes)
        {
            throw new InvalidOperationException(
                $"Sealed segment byte length ({rawManifest.TotalBytes}) did not match written total ({totalBytes}).");
        }

        var manifest = rawManifest with
        {
            FormatVersion = ColdSegmentFormat.CurrentFormatVersion,
            RecordCount = effectiveRecordCount,
        };

        if (publishManifest)
        {
            await _segmentStore.PublishManifestAsync(manifest, ct).ConfigureAwait(false);
        }

        return manifest;
    }

    /// <inheritdoc />
    public void Dispose()
    {
        if (_disposed)
        {
            return;
        }

        _disposed = true;
        _internalHasher.Dispose();
    }

    private async ValueTask EnsureHeaderWrittenAsync(CancellationToken ct)
    {
        if (_headerWritten)
        {
            return;
        }

        var headerBytes = ColdSegmentBinaryHelpers.SerializeHeader(
            _partitionId,
            _segmentId,
            _schemaHash,
            _options.TimeProvider.GetUtcNow().ToUnixTimeMilliseconds(),
            _options.PageSizeBytes,
            _layout,
            _headerMetadata);

        await WriteSegmentChunkAsync(headerBytes, ct).ConfigureAwait(false);
        _headerWritten = true;
    }

    private async ValueTask FlushPendingPageAsync(CancellationToken ct)
    {
        var recordCount = _pendingRecordOffsets.Count - 1;
        if (recordCount <= 0)
        {
            return;
        }

        var offsetsByteCount = checked((recordCount + 1) * sizeof(uint));
        var uncompressedLen = checked(4 + offsetsByteCount + _pendingSlab.WrittenCount);
        var rawPage = new byte[uncompressedLen];
        var rawSpan = rawPage.AsSpan();

        BinaryPrimitives.WriteInt32LittleEndian(rawSpan[..4], recordCount);
        var pos = 4;
        for (var i = 0; i < _pendingRecordOffsets.Count; i++)
        {
            BinaryPrimitives.WriteUInt32LittleEndian(rawSpan.Slice(pos, 4), _pendingRecordOffsets[i]);
            pos += 4;
        }

        _pendingSlab.WrittenSpan.CopyTo(rawSpan.Slice(pos, _pendingSlab.WrittenCount));

        var actualCodec = ColdSegmentCodec.None;
        ReadOnlyMemory<byte> storedPayload = rawPage;
        byte[]? rentedCompressed = null;

        try
        {
            if (_options.Codec == ColdSegmentCodec.Brotli)
            {
                var maxOut = BrotliEncoder.GetMaxCompressedLength(uncompressedLen);
                rentedCompressed = ArrayPool<byte>.Shared.Rent(maxOut);
                if (BrotliEncoder.TryCompress(
                        rawPage,
                        rentedCompressed.AsSpan(0, maxOut),
                        out var bytesWritten,
                        quality: 4,
                        window: 22) &&
                    bytesWritten > 0 &&
                    bytesWritten < uncompressedLen)
                {
                    actualCodec = ColdSegmentCodec.Brotli;
                    storedPayload = rentedCompressed.AsMemory(0, bytesWritten);
                    PagesCompressedCount++;
                }
                else
                {
                    // High-entropy auto-fallback: never store an inflated compressed page (§7.4).
                    actualCodec = ColdSegmentCodec.None;
                    storedPayload = rawPage;
                    PagesRawStoredCount++;
                    PagesRawFallbackCount++;
                }
            }
            else
            {
                PagesRawStoredCount++;
            }

            var compressedLen = storedPayload.Length;
            var crc32 = Crc32.HashToUInt32(storedPayload.Span);

            var pageFrame = new byte[checked(ColdSegmentFormat.PageHeaderBytes + compressedLen)];
            var frameSpan = pageFrame.AsSpan();
            ColdSegmentFormat.PageHeaderMagic.CopyTo(frameSpan[..8]);
            BinaryPrimitives.WriteInt32LittleEndian(frameSpan.Slice(8, 4), ColdSegmentFormat.CurrentPageVersion);
            BinaryPrimitives.WriteInt32LittleEndian(frameSpan.Slice(12, 4), (int)actualCodec);
            BinaryPrimitives.WriteInt32LittleEndian(frameSpan.Slice(16, 4), recordCount);
            BinaryPrimitives.WriteInt32LittleEndian(frameSpan.Slice(20, 4), uncompressedLen);
            BinaryPrimitives.WriteInt32LittleEndian(frameSpan.Slice(24, 4), compressedLen);
            BinaryPrimitives.WriteUInt32LittleEndian(frameSpan.Slice(28, 4), crc32);
            storedPayload.Span.CopyTo(frameSpan.Slice(ColdSegmentFormat.PageHeaderBytes, compressedLen));

            var pageOffset = _writtenBytes;
            await WriteSegmentChunkAsync(pageFrame, ct).ConfigureAwait(false);

            _pageIndex.Add(new ColdSegmentPageIndexEntry(
                pageOffset,
                compressedLen,
                uncompressedLen,
                _currentPageFirstOrdinal,
                recordCount));

            TotalUncompressedPageBytes += uncompressedLen;
            TotalCompressedPageBytes += compressedLen;
            _currentPageFirstOrdinal += recordCount;
        }
        finally
        {
            if (rentedCompressed is not null)
            {
                ArrayPool<byte>.Shared.Return(rentedCompressed);
            }
        }

        _pendingRecordOffsets.Clear();
        _pendingRecordOffsets.Add(0);
        _pendingSlab.ResetWrittenCount();
    }

    private async ValueTask WriteSegmentChunkAsync(byte[] chunk, CancellationToken ct)
    {
        var offset = await _segmentStore.AppendAsync(_partitionId, _segmentId, chunk, ct).ConfigureAwait(false);
        if (offset != _writtenBytes)
        {
            throw new InvalidOperationException(
                $"Segment store offset drift detected while writing '{_segmentId}': expected {_writtenBytes}, got {offset}.");
        }

        _internalHasher.AppendData(chunk);
        _writtenBytes += chunk.Length;
    }

    private static byte[] SerializePageIndex(List<ColdSegmentPageIndexEntry> entries)
    {
        var buffer = new byte[checked(4 + (entries.Count * ColdSegmentFormat.PageIndexEntryBytes))];
        var span = buffer.AsSpan();
        BinaryPrimitives.WriteInt32LittleEndian(span[..4], entries.Count);

        var offset = 4;
        for (var i = 0; i < entries.Count; i++)
        {
            var e = entries[i];
            BinaryPrimitives.WriteInt64LittleEndian(span.Slice(offset, 8), e.FileOffset);
            offset += 8;
            BinaryPrimitives.WriteInt32LittleEndian(span.Slice(offset, 4), e.CompressedLen);
            offset += 4;
            BinaryPrimitives.WriteInt32LittleEndian(span.Slice(offset, 4), e.UncompressedLen);
            offset += 4;
            BinaryPrimitives.WriteInt64LittleEndian(span.Slice(offset, 8), e.FirstOrdinal);
            offset += 8;
            BinaryPrimitives.WriteInt32LittleEndian(span.Slice(offset, 4), e.RecordCount);
            offset += 4;
        }

        return buffer;
    }

    private void ThrowIfDisposedOrSealed()
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        if (_sealed)
        {
            throw new InvalidOperationException($"ColdSegmentWriter for '{_segmentId}' has already been sealed.");
        }
    }
}
