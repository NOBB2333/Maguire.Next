using System.Buffers.Binary;
using System.IO.Compression;
using System.IO.Hashing;
using System.Security.Cryptography;
using System.Text;
using Crawler.Abstractions.Frontier;
using Crawler.Abstractions.Ports;

namespace Crawler.Frontier.ColdStorage;

/// <summary>
/// Bounded-range random-access reader for immutable L3 cold segments (TECHNICAL-SPEC.md §7.1, §7.4).
/// Loads ONLY the 80-byte footer, sparse page index, and segment header on open — NEVER loading the full segment
/// into memory. Reading any ordinal fetches ONLY the single page containing that ordinal while verifying page magic,
/// format version, bounds, CRC-32, and bounded decompression caps.
/// </summary>
public sealed class ColdSegmentReader
{
    private const int InitialHeaderProbeBytes = 4096;

    private readonly ISegmentStore _segmentStore;
    private readonly SegmentManifest _manifest;
    private readonly int _maxUncompressedPageBytes;
    private readonly int _maxCompressedPageBytes;
    private readonly ColdSegmentPageIndexEntry[] _pageIndex;
    private readonly SemaphoreSlim _filterLoadGate = new(1, 1);

    private BinaryFuseFilter? _cachedFilter;
    private volatile bool _filterLoaded;

    private ColdSegmentReader(
        ISegmentStore segmentStore,
        SegmentManifest manifest,
        ColdSegmentHeader header,
        ColdSegmentFooter footer,
        ColdSegmentPageIndexEntry[] pageIndex,
        int maxUncompressedPageBytes)
    {
        _segmentStore = segmentStore;
        _manifest = manifest;
        Header = header;
        Footer = footer;
        _pageIndex = pageIndex;
        _maxUncompressedPageBytes = maxUncompressedPageBytes;
        var brotliBound = BrotliEncoder.GetMaxCompressedLength(maxUncompressedPageBytes);
        _maxCompressedPageBytes = Math.Min(
            int.MaxValue - ColdSegmentFormat.PageHeaderBytes,
            Math.Max(maxUncompressedPageBytes, brotliBound > 0 ? brotliBound : maxUncompressedPageBytes));
    }

    /// <summary>Gets the verified <see cref="SegmentManifest"/> bound to this reader.</summary>
    public SegmentManifest Manifest => _manifest;

    /// <summary>Gets the parsed segment header.</summary>
    public ColdSegmentHeader Header { get; }

    /// <summary>Gets the parsed fixed 80-byte segment footer.</summary>
    public ColdSegmentFooter Footer { get; }

    /// <summary>Gets the immutable sparse page index entries.</summary>
    public IReadOnlyList<ColdSegmentPageIndexEntry> PageIndex => _pageIndex;

    /// <summary>Gets a value indicating whether this segment embeds an immutable cold filter section.</summary>
    public bool HasColdFilter => Footer.FilterLen > 0;

    /// <summary>
    /// Opens an immutable cold segment by reading ONLY its 80-byte footer, sparse page index, and header via bounded
    /// <see cref="ISegmentStore.ReadRangeAsync"/> calls (zero data pages are read).
    /// </summary>
    public static async ValueTask<ColdSegmentReader> OpenAsync(
        ISegmentStore segmentStore,
        SegmentManifest manifest,
        int maxUncompressedPageBytes = ColdSegmentFormat.DefaultMaxUncompressedPageBytes,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(segmentStore);
        ArgumentNullException.ThrowIfNull(manifest);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maxUncompressedPageBytes);

        if (manifest.TotalBytes < ColdSegmentFormat.FooterBytes)
        {
            throw new InvalidDataException(
                $"Segment '{manifest.SegmentId}' total length ({manifest.TotalBytes}) is smaller than the 80-byte footer.");
        }

        // 1. Bounded read of fixed 80-byte footer with exact length verification (WP06-07).
        var footerBytes = await segmentStore
            .ReadRangeAsync(manifest, manifest.TotalBytes - ColdSegmentFormat.FooterBytes, ColdSegmentFormat.FooterBytes, ct)
            .ConfigureAwait(false);
        if (footerBytes.Length != ColdSegmentFormat.FooterBytes)
        {
            throw new InvalidDataException(
                $"Short footer read for segment '{manifest.SegmentId}': expected {ColdSegmentFormat.FooterBytes}, got {footerBytes.Length}.");
        }

        var footer = ColdSegmentBinaryHelpers.ParseFooter(footerBytes.Span, manifest.TotalBytes);

        // 2. Bounded read of sparse page index with exact length verification.
        var indexBytes = await segmentStore
            .ReadRangeAsync(manifest, footer.PageIndexOffset, footer.PageIndexLen, ct)
            .ConfigureAwait(false);
        if (indexBytes.Length != footer.PageIndexLen)
        {
            throw new InvalidDataException(
                $"Short page index read for segment '{manifest.SegmentId}': expected {footer.PageIndexLen}, got {indexBytes.Length}.");
        }

        var pageIndex = ColdSegmentBinaryHelpers.ParsePageIndex(indexBytes.Span, footer.PageIndexOffset, footer.RecordCount);

        // 3. Bounded read of segment header (never reads data pages).
        var headerMaxEnd = pageIndex.Length > 0 ? pageIndex[0].FileOffset : footer.PageIndexOffset;
        var initialProbeLen = (int)Math.Min(InitialHeaderProbeBytes, headerMaxEnd);
        var headerPrefix = await segmentStore
            .ReadRangeAsync(manifest, 0, initialProbeLen, ct)
            .ConfigureAwait(false);
        if (headerPrefix.Length != initialProbeLen)
        {
            throw new InvalidDataException(
                $"Short header probe read for segment '{manifest.SegmentId}': expected {initialProbeLen}, got {headerPrefix.Length}.");
        }

        ReadOnlyMemory<byte> fullHeaderMemory = headerPrefix;
        if (!ColdSegmentBinaryHelpers.TryComputeHeaderTotalBytes(headerPrefix.Span, out var headerTotalBytes))
        {
            // Large header identifier/metadata edge case: read exact upper bound up to page section.
            var fullReadLen = (int)Math.Min(headerMaxEnd, ColdSegmentFormat.MaxHeaderMetadataBytes + 1024);
            fullHeaderMemory = await segmentStore
                .ReadRangeAsync(manifest, 0, fullReadLen, ct)
                .ConfigureAwait(false);
            if (fullHeaderMemory.Length != fullReadLen)
            {
                throw new InvalidDataException(
                    $"Short extended header read for segment '{manifest.SegmentId}': expected {fullReadLen}, got {fullHeaderMemory.Length}.");
            }

            if (!ColdSegmentBinaryHelpers.TryComputeHeaderTotalBytes(fullHeaderMemory.Span, out headerTotalBytes))
            {
                throw new InvalidDataException("Cold segment header is truncated.");
            }
        }

        if (headerTotalBytes > headerMaxEnd)
        {
            throw new InvalidDataException("Cold segment header extends past the start of page data.");
        }

        if (headerTotalBytes > fullHeaderMemory.Length)
        {
            fullHeaderMemory = await segmentStore
                .ReadRangeAsync(manifest, 0, headerTotalBytes, ct)
                .ConfigureAwait(false);
            if (fullHeaderMemory.Length != headerTotalBytes)
            {
                throw new InvalidDataException(
                    $"Short full header read for segment '{manifest.SegmentId}': expected {headerTotalBytes}, got {fullHeaderMemory.Length}.");
            }
        }

        var header = ColdSegmentBinaryHelpers.ParseHeader(fullHeaderMemory.Span[..headerTotalBytes]);
        if (pageIndex.Length > 0 && pageIndex[0].FileOffset < header.HeaderTotalBytes)
        {
            throw new InvalidDataException(
                $"Cold segment page 0 FileOffset ({pageIndex[0].FileOffset}) overlaps header ({header.HeaderTotalBytes} bytes).");
        }
        if (header.PartitionId != manifest.PartitionId)
        {
            throw new InvalidDataException(
                $"Cold segment header PartitionId ({header.PartitionId}) does not match manifest ({manifest.PartitionId}).");
        }

        if (!string.Equals(header.SegmentId, manifest.SegmentId, StringComparison.Ordinal))
        {
            throw new InvalidDataException(
                $"Cold segment header SegmentId ('{header.SegmentId}') does not match manifest ('{manifest.SegmentId}').");
        }

        return new ColdSegmentReader(segmentStore, manifest, header, footer, pageIndex, maxUncompressedPageBytes);
    }

    /// <summary>
    /// Lazily reads ONLY the embedded cold filter section via a single bounded <see cref="ISegmentStore.ReadRangeAsync"/>
    /// call and deserializes the immutable <see cref="BinaryFuseFilter"/>, or returns <see langword="null"/> if absent.
    /// Thread-safe across concurrent readers (WP06-13).
    /// </summary>
    public async ValueTask<BinaryFuseFilter?> ReadColdFilterAsync(CancellationToken ct = default)
    {
        if (_filterLoaded)
        {
            return _cachedFilter;
        }

        await _filterLoadGate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            if (_filterLoaded)
            {
                return _cachedFilter;
            }

            if (Footer.FilterLen == 0)
            {
                _filterLoaded = true;
                return null;
            }

            var filterBytes = await _segmentStore
                .ReadRangeAsync(_manifest, Footer.FilterOffset, Footer.FilterLen, ct)
                .ConfigureAwait(false);
            if (filterBytes.Length != Footer.FilterLen)
            {
                throw new InvalidDataException(
                    $"Short cold filter read for segment '{_manifest.SegmentId}': expected {Footer.FilterLen}, got {filterBytes.Length}.");
            }

            _cachedFilter = BinaryFuseFilter.Deserialize(filterBytes.Span);
            _filterLoaded = true;
            return _cachedFilter;
        }
        finally
        {
            _filterLoadGate.Release();
        }
    }

    /// <summary>
    /// Reads and cryptographically/structurally validates ONLY page <paramref name="pageIndex"/> via a single bounded
    /// <see cref="ISegmentStore.ReadRangeAsync"/> call.
    /// </summary>
    public async ValueTask<ColdSegmentPage> ReadPageAsync(int pageIndex, CancellationToken ct = default)
    {
        if ((uint)pageIndex >= (uint)_pageIndex.Length)
        {
            throw new ArgumentOutOfRangeException(
                nameof(pageIndex),
                pageIndex,
                $"PageIndex must be in [0, {_pageIndex.Length}).");
        }

        var entry = _pageIndex[pageIndex];
        if (entry.UncompressedLen <= 0 || entry.UncompressedLen > _maxUncompressedPageBytes)
        {
            throw new InvalidDataException(
                $"Page {pageIndex} uncompressed length ({entry.UncompressedLen}) exceeds MaxUncompressedPageBytes ({_maxUncompressedPageBytes}).");
        }

        // WP06-07: Cap CompressedLen BEFORE ReadRangeAsync to prevent crafted CompressedLen OOM DoS!
        if (entry.CompressedLen <= 0 || entry.CompressedLen > _maxCompressedPageBytes)
        {
            throw new InvalidDataException(
                $"Page {pageIndex} compressed length ({entry.CompressedLen}) exceeds MaxCompressedPageBytes ({_maxCompressedPageBytes}).");
        }

        var frame = await _segmentStore
            .ReadRangeAsync(_manifest, entry.FileOffset, entry.FrameByteLength, ct)
            .ConfigureAwait(false);
        if (frame.Length != entry.FrameByteLength)
        {
            throw new InvalidDataException(
                $"Short page read for page {pageIndex}: expected {entry.FrameByteLength} bytes, got {frame.Length}.");
        }

        return DecodeAndVerifyPage(pageIndex, entry, frame.Span, _maxUncompressedPageBytes);
    }

    /// <summary>
    /// Locates the single page containing <paramref name="ordinal"/> via O(log P) binary search over the sparse page index,
    /// reads ONLY that page, and returns the verified record payload bytes.
    /// </summary>
    public async ValueTask<ReadOnlyMemory<byte>> ReadRecordAsync(long ordinal, CancellationToken ct = default)
    {
        var pageIndex = FindPageIndexForOrdinal(ordinal);
        var page = await ReadPageAsync(pageIndex, ct).ConfigureAwait(false);
        return page.GetRecordByOrdinal(ordinal);
    }

    /// <summary>
    /// Reads ONLY the minimal contiguous page(s) overlapping <c>[fromOrdinal, fromOrdinal + count)</c> and returns the
    /// exact <c>(Ordinal, Payload)</c> sequence.
    /// </summary>
    public async ValueTask<IReadOnlyList<(long Ordinal, ReadOnlyMemory<byte> Payload)>> ReadRecordRangeAsync(
        long fromOrdinal,
        int count,
        CancellationToken ct = default)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(fromOrdinal);
        ArgumentOutOfRangeException.ThrowIfNegative(count);
        if (count == 0)
        {
            return [];
        }

        if (fromOrdinal > Footer.RecordCount || count > Footer.RecordCount - fromOrdinal)
        {
            throw new ArgumentOutOfRangeException(
                nameof(count),
                count,
                $"Requested range [{fromOrdinal}, +{count}) exceeds segment RecordCount ({Footer.RecordCount}).");
        }

        var toExclusive = fromOrdinal + count;

        var results = new List<(long Ordinal, ReadOnlyMemory<byte> Payload)>(count);
        var currentOrdinal = fromOrdinal;
        var pageIndex = FindPageIndexForOrdinal(currentOrdinal);

        while (currentOrdinal < toExclusive)
        {
            var page = await ReadPageAsync(pageIndex, ct).ConfigureAwait(false);
            var endInPage = Math.Min(toExclusive, page.FirstOrdinal + page.RecordCount);
            for (var ord = currentOrdinal; ord < endInPage; ord++)
            {
                results.Add((ord, page.GetRecordByOrdinal(ord)));
            }

            currentOrdinal = endInPage;
            pageIndex++;
        }

        return results;
    }

    /// <summary>
    /// Performs full end-to-end integrity verification across the entire segment using bounded chunk reads
    /// (verified to work with arbitrary chunk sizes including 1-byte reads): validates header, footer, internal footer
    /// SHA-256, external <see cref="SegmentManifest.Sha256Hex"/>, and optionally every page's CRC-32 and payload framing.
    /// </summary>
    public async ValueTask VerifyIntegrityAsync(
        int chunkSizeBytes = 64 * 1024,
        bool verifyAllPages = true,
        CancellationToken ct = default)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(chunkSizeBytes);

        var totalBytes = _manifest.TotalBytes;
        var internalHashEnd = totalBytes - (ColdSegmentFormat.FooterBytes - ColdSegmentFormat.FooterSha256Offset);

        using var fullHasher = IncrementalHash.CreateHash(HashAlgorithmName.SHA256);
        using var internalHasher = IncrementalHash.CreateHash(HashAlgorithmName.SHA256);

        long offset = 0;
        while (offset < totalBytes)
        {
            ct.ThrowIfCancellationRequested();
            var toRead = (int)Math.Min(chunkSizeBytes, totalBytes - offset);
            var chunk = await _segmentStore.ReadRangeAsync(_manifest, offset, toRead, ct).ConfigureAwait(false);
            if (chunk.Length != toRead)
            {
                throw new InvalidDataException(
                    $"Segment '{_manifest.SegmentId}' read truncated at offset {offset}: expected {toRead} bytes, got {chunk.Length}.");
            }

            var span = chunk.Span;
            fullHasher.AppendData(span);

            if (offset < internalHashEnd)
            {
                var internalCount = (int)Math.Min(span.Length, internalHashEnd - offset);
                internalHasher.AppendData(span[..internalCount]);
            }

            offset += span.Length;
        }

        var computedFullHex = Convert.ToHexStringLower(fullHasher.GetHashAndReset());
        var computedInternalHex = Convert.ToHexStringLower(internalHasher.GetHashAndReset());

        if (!FixedTimeEqualsAscii(computedInternalHex, Footer.InternalSha256Hex))
        {
            throw new InvalidDataException(
                $"Cold segment '{_manifest.SegmentId}' internal footer SHA-256 mismatch: expected '{Footer.InternalSha256Hex}', computed '{computedInternalHex}'.");
        }

        if (!string.IsNullOrWhiteSpace(_manifest.Sha256Hex) &&
            !FixedTimeEqualsAscii(computedFullHex, _manifest.Sha256Hex.Trim().ToLowerInvariant()))
        {
            throw new InvalidDataException(
                $"Cold segment '{_manifest.SegmentId}' manifest SHA-256 mismatch: expected '{_manifest.Sha256Hex}', computed '{computedFullHex}'.");
        }

        if (verifyAllPages)
        {
            for (var p = 0; p < _pageIndex.Length; p++)
            {
                _ = await ReadPageAsync(p, ct).ConfigureAwait(false);
            }
        }
    }

    /// <summary>Finds the 0-based page index containing <paramref name="ordinal"/> in O(log P) time.</summary>
    public int FindPageIndexForOrdinal(long ordinal)
    {
        if (ordinal < 0 || _pageIndex.Length == 0)
        {
            throw new ArgumentOutOfRangeException(
                nameof(ordinal),
                ordinal,
                $"Ordinal {ordinal} is out of bounds for segment '{_manifest.SegmentId}' (pages: {_pageIndex.Length}).");
        }

        var lo = 0;
        var hi = _pageIndex.Length - 1;
        while (lo <= hi)
        {
            var mid = lo + ((hi - lo) / 2);
            var entry = _pageIndex[mid];
            if (ordinal < entry.FirstOrdinal)
            {
                hi = mid - 1;
            }
            else if (ordinal >= entry.EndOrdinalExclusive)
            {
                lo = mid + 1;
            }
            else
            {
                return mid;
            }
        }

        throw new ArgumentOutOfRangeException(
            nameof(ordinal),
            ordinal,
            $"Ordinal {ordinal} was not found in sparse page index for segment '{_manifest.SegmentId}'.");
    }

    private static ColdSegmentPage DecodeAndVerifyPage(
        int pageIndex,
        ColdSegmentPageIndexEntry indexEntry,
        ReadOnlySpan<byte> frame,
        int maxUncompressedPageBytes)
    {
        if (frame.Length < ColdSegmentFormat.PageHeaderBytes)
        {
            throw new InvalidDataException($"Page {pageIndex} frame is truncated.");
        }

        if (!frame[..8].SequenceEqual(ColdSegmentFormat.PageHeaderMagic))
        {
            throw new InvalidDataException($"Page {pageIndex} magic header mismatch.");
        }

        var pageVersion = BinaryPrimitives.ReadInt32LittleEndian(frame.Slice(8, 4));
        if (pageVersion != ColdSegmentFormat.CurrentPageVersion)
        {
            throw new InvalidDataException($"Unsupported page version {pageVersion} in page {pageIndex}.");
        }

        var codecRaw = BinaryPrimitives.ReadInt32LittleEndian(frame.Slice(12, 4));
        if (!Enum.IsDefined((ColdSegmentCodec)codecRaw))
        {
            throw new InvalidDataException($"Unknown ColdSegmentCodec {codecRaw} in page {pageIndex}.");
        }

        var codec = (ColdSegmentCodec)codecRaw;
        var recordCount = BinaryPrimitives.ReadInt32LittleEndian(frame.Slice(16, 4));
        var uncompressedLen = BinaryPrimitives.ReadInt32LittleEndian(frame.Slice(20, 4));
        var compressedLen = BinaryPrimitives.ReadInt32LittleEndian(frame.Slice(24, 4));
        var storedCrc32 = BinaryPrimitives.ReadUInt32LittleEndian(frame.Slice(28, 4));

        if (recordCount != indexEntry.RecordCount ||
            uncompressedLen != indexEntry.UncompressedLen ||
            compressedLen != indexEntry.CompressedLen)
        {
            throw new InvalidDataException($"Page {pageIndex} header metadata disagrees with sparse page index.");
        }

        if (recordCount <= 0 || compressedLen <= 0 || uncompressedLen <= 0 || uncompressedLen > maxUncompressedPageBytes)
        {
            throw new InvalidDataException($"Page {pageIndex} dimensions exceed allowed bounds.");
        }

        if (frame.Length != checked(ColdSegmentFormat.PageHeaderBytes + compressedLen))
        {
            throw new InvalidDataException($"Page {pageIndex} frame length mismatch.");
        }

        var payloadSpan = frame.Slice(ColdSegmentFormat.PageHeaderBytes, compressedLen);
        var computedCrc32 = Crc32.HashToUInt32(payloadSpan);
        if (computedCrc32 != storedCrc32)
        {
            throw new InvalidDataException(
                $"Page {pageIndex} CRC-32 mismatch: expected 0x{storedCrc32:x8}, computed 0x{computedCrc32:x8}.");
        }

        byte[] uncompressedBytes;
        if (codec == ColdSegmentCodec.None)
        {
            if (compressedLen != uncompressedLen)
            {
                throw new InvalidDataException(
                    $"Uncompressed page {pageIndex} has mismatched compressedLen ({compressedLen}) and uncompressedLen ({uncompressedLen}).");
            }

            uncompressedBytes = payloadSpan.ToArray();
        }
        else
        {
            uncompressedBytes = DecompressBrotliBounded(payloadSpan, uncompressedLen, maxUncompressedPageBytes, pageIndex);
        }

        return ParseUncompressedPagePayload(
            pageIndex,
            indexEntry.FirstOrdinal,
            codec,
            recordCount,
            uncompressedLen,
            compressedLen,
            uncompressedBytes);
    }

    private static byte[] DecompressBrotliBounded(
        ReadOnlySpan<byte> compressed,
        int expectedUncompressedLen,
        int maxUncompressedPageBytes,
        int pageIndex)
    {
        if (expectedUncompressedLen > maxUncompressedPageBytes)
        {
            throw new InvalidDataException($"Page {pageIndex} exceeds decompression cap ({maxUncompressedPageBytes} bytes).");
        }

        using var decoder = new BrotliDecoder();
        var output = new byte[expectedUncompressedLen];
        var src = compressed;
        var totalWritten = 0;

        while (true)
        {
            var status = decoder.Decompress(
                src,
                output.AsSpan(totalWritten),
                out var consumed,
                out var written);
            src = src[consumed..];
            totalWritten += written;

            if (status == System.Buffers.OperationStatus.Done)
            {
                if (!src.IsEmpty)
                {
                    throw new InvalidDataException($"Page {pageIndex} Brotli stream contains trailing garbage bytes.");
                }

                break;
            }

            if (status == System.Buffers.OperationStatus.DestinationTooSmall)
            {
                throw new InvalidDataException(
                    $"Page {pageIndex} decompressed output exceeded declared uncompressed length ({expectedUncompressedLen}) — possible zip bomb.");
            }

            if (status != System.Buffers.OperationStatus.NeedMoreData || (consumed == 0 && written == 0))
            {
                throw new InvalidDataException($"Page {pageIndex} Brotli stream is corrupt ({status}).");
            }
        }

        if (totalWritten != expectedUncompressedLen)
        {
            throw new InvalidDataException(
                $"Page {pageIndex} decompressed length ({totalWritten}) does not match header uncompressedLen ({expectedUncompressedLen}).");
        }

        return output;
    }

    private static ColdSegmentPage ParseUncompressedPagePayload(
        int pageIndex,
        long firstOrdinal,
        ColdSegmentCodec codec,
        int expectedRecordCount,
        int uncompressedLen,
        int compressedLen,
        byte[] payload)
    {
        if (payload.Length < 4)
        {
            throw new InvalidDataException($"Page {pageIndex} uncompressed payload is truncated.");
        }

        var span = payload.AsSpan();
        var recordCount = BinaryPrimitives.ReadInt32LittleEndian(span[..4]);
        if (recordCount != expectedRecordCount)
        {
            throw new InvalidDataException(
                $"Page {pageIndex} inner record count ({recordCount}) disagrees with header ({expectedRecordCount}).");
        }

        // WP06-07: Compute in 64-bit before adding 1 so recordCount == int.MaxValue can never overflow signed Int32!
        var offsetTableBytes = ((long)recordCount + 1L) * sizeof(uint);
        if (recordCount <= 0 || offsetTableBytes > payload.Length - 4L)
        {
            throw new InvalidDataException($"Page {pageIndex} 32-bit offset table exceeds payload length.");
        }

        var slabOffset = checked((int)(4 + offsetTableBytes));
        var slabLength = payload.Length - slabOffset;
        var offsets = new uint[recordCount + 1];
        var pos = 4;
        uint prev = 0;

        for (var i = 0; i <= recordCount; i++)
        {
            var cur = BinaryPrimitives.ReadUInt32LittleEndian(span.Slice(pos, 4));
            pos += 4;
            if (i == 0 && cur != 0)
            {
                throw new InvalidDataException($"Page {pageIndex} offset[0] must be 0, got {cur}.");
            }

            if (cur < prev || cur > (uint)slabLength)
            {
                throw new InvalidDataException($"Page {pageIndex} offset[{i}] ({cur}) is non-monotonic or out of slab bounds ({slabLength}).");
            }

            offsets[i] = cur;
            prev = cur;
        }

        if (offsets[recordCount] != (uint)slabLength)
        {
            throw new InvalidDataException(
                $"Page {pageIndex} terminal offset ({offsets[recordCount]}) does not match slab byte length ({slabLength}).");
        }

        var slab = slabLength == 0 ? [] : payload.AsSpan(slabOffset, slabLength).ToArray();
        return new ColdSegmentPage(pageIndex, firstOrdinal, codec, uncompressedLen, compressedLen, offsets, slab);
    }

    private static bool FixedTimeEqualsAscii(string left, string right)
    {
        var a = Encoding.ASCII.GetBytes(left);
        var b = Encoding.ASCII.GetBytes(right);
        return a.Length == b.Length && CryptographicOperations.FixedTimeEquals(a, b);
    }
}
