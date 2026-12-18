using System.Buffers.Binary;
using System.Text;
using Crawler.Abstractions.Frontier;
using Crawler.Abstractions.Identifiers;

namespace Crawler.Frontier.ColdStorage;

/// <summary>
/// Portable little-endian binary constants, headers, sparse page index entries, and fixed 80-byte footer
/// for immutable L3 cold segments (TECHNICAL-SPEC.md §7.1, §7.4).
/// Never uses raw CLR struct layout as a persistence format.
/// </summary>
public static class ColdSegmentFormat
{
    /// <summary>8-byte ASCII segment header magic (<c>"CRWLSEG1"</c>).</summary>
    public static ReadOnlySpan<byte> SegmentHeaderMagic => "CRWLSEG1"u8;

    /// <summary>8-byte ASCII page header magic (<c>"CRWLPG01"</c>).</summary>
    public static ReadOnlySpan<byte> PageHeaderMagic => "CRWLPG01"u8;

    /// <summary>8-byte ASCII footer magic (<c>"1GESLWRC"</c>).</summary>
    public static ReadOnlySpan<byte> FooterMagic => "1GESLWRC"u8;

    /// <summary>Current binary cold segment format version.</summary>
    public const int CurrentFormatVersion = 1;

    /// <summary>Current binary page header version.</summary>
    public const int CurrentPageVersion = 1;

    /// <summary>Fixed byte size of every page header (32 bytes).</summary>
    public const int PageHeaderBytes = 32;

    /// <summary>Fixed byte size of every sparse page index entry (28 bytes).</summary>
    public const int PageIndexEntryBytes = 28;

    /// <summary>Fixed byte size of the immutable segment footer (80 bytes).</summary>
    public const int FooterBytes = 80;

    /// <summary>Byte offset within the 80-byte footer where the 32-byte SHA-256 digest starts (everything before it is hashed).</summary>
    public const int FooterSha256Offset = 40;

    /// <summary>Minimum configurable target page size (64 KiB per TECHNICAL-SPEC.md §7.4).</summary>
    public const int MinPageSizeBytes = 64 * 1024;

    /// <summary>Default target page size (256 KiB per TECHNICAL-SPEC.md §7.4).</summary>
    public const int DefaultPageSizeBytes = 256 * 1024;

    /// <summary>Maximum configurable target page size (1 MiB per TECHNICAL-SPEC.md §7.4).</summary>
    public const int MaxPageSizeBytes = 1024 * 1024;

    /// <summary>Default hard upper bound on decompressed page payload bytes protecting against decompression bombs (16 MiB).</summary>
    public const int DefaultMaxUncompressedPageBytes = 16 * 1024 * 1024;

    /// <summary>Maximum allowed header metadata payload size (4 MiB).</summary>
    public const int MaxHeaderMetadataBytes = 4 * 1024 * 1024;

    /// <summary>Maximum allowed UTF-8 byte length for segment ID or schema hash in the header.</summary>
    public const int MaxHeaderIdentifierBytes = 256;

    /// <summary>Maximum allowed serialized page index length (64 MiB).</summary>
    public const int MaxPageIndexBytes = 64 * 1024 * 1024;

    /// <summary>Maximum allowed serialized cold filter length (128 MiB).</summary>
    public const int MaxColdFilterBytes = 128 * 1024 * 1024;

    internal static readonly Encoding StrictUtf8 = new UTF8Encoding(encoderShouldEmitUTF8Identifier: false, throwOnInvalidBytes: true);
}

/// <summary>
/// Parsed immutable header of an L3 cold segment.
/// </summary>
public sealed record ColdSegmentHeader(
    int FormatVersion,
    PartitionId PartitionId,
    string SegmentId,
    string SchemaHash,
    long CreationEpochMs,
    int PageSizeBytes,
    TaskStorageLayout Layout,
    ReadOnlyMemory<byte> MetadataBytes,
    int HeaderTotalBytes);

/// <summary>
/// Single entry in the sparse page index mapping an ordinal range to an exact physical page byte offset.
/// </summary>
public readonly record struct ColdSegmentPageIndexEntry(
    long FileOffset,
    int CompressedLen,
    int UncompressedLen,
    long FirstOrdinal,
    int RecordCount)
{
    /// <summary>Gets the exclusive ending ordinal covered by this page.</summary>
    public long EndOrdinalExclusive => FirstOrdinal + RecordCount;

    /// <summary>Gets the exact on-disk frame byte length (<see cref="ColdSegmentFormat.PageHeaderBytes"/> + <see cref="CompressedLen"/>).</summary>
    public int FrameByteLength => checked(ColdSegmentFormat.PageHeaderBytes + CompressedLen);
}

/// <summary>
/// Parsed fixed 80-byte footer of an immutable L3 cold segment.
/// </summary>
public sealed record ColdSegmentFooter(
    long PageIndexOffset,
    int PageIndexLen,
    long FilterOffset,
    int FilterLen,
    long RecordCount,
    long TotalBytes,
    string InternalSha256Hex);

/// <summary>
/// Decoded and CRC-verified immutable page read from an L3 cold segment.
/// </summary>
public sealed class ColdSegmentPage
{
    private readonly byte[] _slab;
    private readonly uint[] _offsets;

    internal ColdSegmentPage(
        int pageIndex,
        long firstOrdinal,
        ColdSegmentCodec storedCodec,
        int uncompressedLength,
        int compressedLength,
        uint[] offsets,
        byte[] slab)
    {
        PageIndex = pageIndex;
        FirstOrdinal = firstOrdinal;
        StoredCodec = storedCodec;
        UncompressedLength = uncompressedLength;
        CompressedLength = compressedLength;
        _offsets = offsets;
        _slab = slab;
    }

    /// <summary>Gets the 0-based index of this page inside the segment.</summary>
    public int PageIndex { get; }

    /// <summary>Gets the first segment-local ordinal stored in this page.</summary>
    public long FirstOrdinal { get; }

    /// <summary>Gets the codec actually stored on disk for this page (reflecting high-entropy raw fallback).</summary>
    public ColdSegmentCodec StoredCodec { get; }

    /// <summary>Gets the verified uncompressed page payload length in bytes.</summary>
    public int UncompressedLength { get; }

    /// <summary>Gets the stored payload length in bytes on disk.</summary>
    public int CompressedLength { get; }

    /// <summary>Gets the number of records stored in this page.</summary>
    public int RecordCount => _offsets.Length - 1;

    /// <summary>Returns the exact immutable record payload bytes for <paramref name="localIndex"/> (<c>0..RecordCount-1</c>).</summary>
    public ReadOnlyMemory<byte> GetRecord(int localIndex)
    {
        if ((uint)localIndex >= (uint)RecordCount)
        {
            throw new ArgumentOutOfRangeException(nameof(localIndex), localIndex, $"Local index must be in [0, {RecordCount}).");
        }

        var start = checked((int)_offsets[localIndex]);
        var end = checked((int)_offsets[localIndex + 1]);
        return _slab.AsMemory(start, end - start);
    }

    /// <summary>Returns the exact record payload bytes for segment-local <paramref name="ordinal"/>.</summary>
    public ReadOnlyMemory<byte> GetRecordByOrdinal(long ordinal)
    {
        var localIndex = ordinal - FirstOrdinal;
        if (localIndex < 0 || localIndex >= RecordCount)
        {
            throw new ArgumentOutOfRangeException(
                nameof(ordinal),
                ordinal,
                $"Ordinal {ordinal} is outside page range [{FirstOrdinal}, {FirstOrdinal + RecordCount}).");
        }

        return GetRecord((int)localIndex);
    }
}

internal static class ColdSegmentBinaryHelpers
{
    public static byte[] SerializeHeader(
        PartitionId partitionId,
        string segmentId,
        string schemaHash,
        long creationEpochMs,
        int pageSizeBytes,
        TaskStorageLayout layout,
        ReadOnlySpan<byte> metadataBytes)
    {
        var segIdBytes = ColdSegmentFormat.StrictUtf8.GetBytes(segmentId);
        if (segIdBytes.Length == 0 || segIdBytes.Length > ColdSegmentFormat.MaxHeaderIdentifierBytes)
        {
            throw new ArgumentException($"SegmentId UTF-8 byte length must be in [1, {ColdSegmentFormat.MaxHeaderIdentifierBytes}].", nameof(segmentId));
        }

        var schemaBytes = ColdSegmentFormat.StrictUtf8.GetBytes(schemaHash);
        if (schemaBytes.Length > ColdSegmentFormat.MaxHeaderIdentifierBytes)
        {
            throw new ArgumentException($"SchemaHash UTF-8 byte length exceeds {ColdSegmentFormat.MaxHeaderIdentifierBytes}.", nameof(schemaHash));
        }

        if (metadataBytes.Length > ColdSegmentFormat.MaxHeaderMetadataBytes)
        {
            throw new ArgumentException($"MetadataBytes length exceeds {ColdSegmentFormat.MaxHeaderMetadataBytes}.", nameof(metadataBytes));
        }

        // magic(8) + formatVersion(4) + partitionId(4) + segIdLen(4) + segId + schemaLen(4) + schema
        // + creationEpoch(8) + pageSizeBytes(4) + layout(4) + reserved(4) + metadataLen(4) + metadata
        var totalLength = checked(
            8 + 4 + 4 +
            4 + segIdBytes.Length +
            4 + schemaBytes.Length +
            8 + 4 + 4 + 4 +
            4 + metadataBytes.Length);

        var buffer = new byte[totalLength];
        var span = buffer.AsSpan();
        var offset = 0;

        ColdSegmentFormat.SegmentHeaderMagic.CopyTo(span.Slice(offset, 8));
        offset += 8;
        BinaryPrimitives.WriteInt32LittleEndian(span.Slice(offset, 4), ColdSegmentFormat.CurrentFormatVersion);
        offset += 4;
        BinaryPrimitives.WriteInt32LittleEndian(span.Slice(offset, 4), partitionId.Value);
        offset += 4;

        BinaryPrimitives.WriteInt32LittleEndian(span.Slice(offset, 4), segIdBytes.Length);
        offset += 4;
        segIdBytes.CopyTo(span.Slice(offset, segIdBytes.Length));
        offset += segIdBytes.Length;

        BinaryPrimitives.WriteInt32LittleEndian(span.Slice(offset, 4), schemaBytes.Length);
        offset += 4;
        schemaBytes.CopyTo(span.Slice(offset, schemaBytes.Length));
        offset += schemaBytes.Length;

        BinaryPrimitives.WriteInt64LittleEndian(span.Slice(offset, 8), creationEpochMs);
        offset += 8;
        BinaryPrimitives.WriteInt32LittleEndian(span.Slice(offset, 4), pageSizeBytes);
        offset += 4;
        BinaryPrimitives.WriteInt32LittleEndian(span.Slice(offset, 4), (int)layout);
        offset += 4;
        BinaryPrimitives.WriteInt32LittleEndian(span.Slice(offset, 4), 0); // reserved
        offset += 4;

        BinaryPrimitives.WriteInt32LittleEndian(span.Slice(offset, 4), metadataBytes.Length);
        offset += 4;
        if (!metadataBytes.IsEmpty)
        {
            metadataBytes.CopyTo(span.Slice(offset, metadataBytes.Length));
        }

        return buffer;
    }

    public static bool TryComputeHeaderTotalBytes(ReadOnlySpan<byte> prefix, out int totalBytes)
    {
        totalBytes = 0;
        if (prefix.Length < 24)
        {
            return false;
        }

        if (!prefix[..8].SequenceEqual(ColdSegmentFormat.SegmentHeaderMagic))
        {
            throw new InvalidDataException("Cold segment header magic mismatch.");
        }

        var version = BinaryPrimitives.ReadInt32LittleEndian(prefix.Slice(8, 4));
        if (version != ColdSegmentFormat.CurrentFormatVersion)
        {
            throw new InvalidDataException($"Unsupported cold segment format version {version}.");
        }

        var offset = 16;
        var segIdLen = BinaryPrimitives.ReadInt32LittleEndian(prefix.Slice(offset, 4));
        if (segIdLen <= 0 || segIdLen > ColdSegmentFormat.MaxHeaderIdentifierBytes)
        {
            throw new InvalidDataException($"Invalid cold segment SegmentId length {segIdLen}.");
        }

        offset += 4 + segIdLen;
        if (prefix.Length < offset + 4)
        {
            return false;
        }

        var schemaLen = BinaryPrimitives.ReadInt32LittleEndian(prefix.Slice(offset, 4));
        if (schemaLen < 0 || schemaLen > ColdSegmentFormat.MaxHeaderIdentifierBytes)
        {
            throw new InvalidDataException($"Invalid cold segment SchemaHash length {schemaLen}.");
        }

        offset += 4 + schemaLen + 8 + 4 + 4 + 4;
        if (prefix.Length < offset + 4)
        {
            return false;
        }

        var metadataLen = BinaryPrimitives.ReadInt32LittleEndian(prefix.Slice(offset, 4));
        if (metadataLen < 0 || metadataLen > ColdSegmentFormat.MaxHeaderMetadataBytes)
        {
            throw new InvalidDataException($"Invalid cold segment Metadata length {metadataLen}.");
        }

        totalBytes = checked(offset + 4 + metadataLen);
        return true;
    }

    public static ColdSegmentHeader ParseHeader(ReadOnlySpan<byte> data)
    {
        if (!TryComputeHeaderTotalBytes(data, out var totalBytes) || data.Length < totalBytes)
        {
            throw new InvalidDataException("Cold segment header is truncated.");
        }

        var version = BinaryPrimitives.ReadInt32LittleEndian(data.Slice(8, 4));
        var partitionId = new PartitionId(BinaryPrimitives.ReadInt32LittleEndian(data.Slice(12, 4)));

        var offset = 16;
        var segIdLen = BinaryPrimitives.ReadInt32LittleEndian(data.Slice(offset, 4));
        offset += 4;
        var segmentId = ColdSegmentFormat.StrictUtf8.GetString(data.Slice(offset, segIdLen));
        offset += segIdLen;

        var schemaLen = BinaryPrimitives.ReadInt32LittleEndian(data.Slice(offset, 4));
        offset += 4;
        var schemaHash = schemaLen == 0 ? string.Empty : ColdSegmentFormat.StrictUtf8.GetString(data.Slice(offset, schemaLen));
        offset += schemaLen;

        var creationEpochMs = BinaryPrimitives.ReadInt64LittleEndian(data.Slice(offset, 8));
        offset += 8;
        var pageSizeBytes = BinaryPrimitives.ReadInt32LittleEndian(data.Slice(offset, 4));
        offset += 4;
        var layoutRaw = BinaryPrimitives.ReadInt32LittleEndian(data.Slice(offset, 4));
        offset += 4;
        var reserved = BinaryPrimitives.ReadInt32LittleEndian(data.Slice(offset, 4));
        offset += 4;

        if (pageSizeBytes < ColdSegmentFormat.MinPageSizeBytes || pageSizeBytes > ColdSegmentFormat.MaxPageSizeBytes)
        {
            throw new InvalidDataException($"Cold segment PageSizeBytes {pageSizeBytes} is outside valid bounds.");
        }

        if (!Enum.IsDefined((TaskStorageLayout)layoutRaw))
        {
            throw new InvalidDataException($"Unknown cold segment TaskStorageLayout value {layoutRaw}.");
        }

        if (reserved != 0)
        {
            throw new InvalidDataException($"Cold segment header reserved field must be 0, got {reserved}.");
        }

        var metadataLen = BinaryPrimitives.ReadInt32LittleEndian(data.Slice(offset, 4));
        offset += 4;
        var metadata = metadataLen == 0 ? ReadOnlyMemory<byte>.Empty : data.Slice(offset, metadataLen).ToArray();

        return new ColdSegmentHeader(
            version,
            partitionId,
            segmentId,
            schemaHash,
            creationEpochMs,
            pageSizeBytes,
            (TaskStorageLayout)layoutRaw,
            metadata,
            totalBytes);
    }

    public static ColdSegmentFooter ParseFooter(ReadOnlySpan<byte> data, long expectedTotalBytes)
    {
        if (data.Length != ColdSegmentFormat.FooterBytes)
        {
            throw new InvalidDataException($"Cold segment footer must be exactly {ColdSegmentFormat.FooterBytes} bytes.");
        }

        if (!data.Slice(72, 8).SequenceEqual(ColdSegmentFormat.FooterMagic))
        {
            throw new InvalidDataException("Cold segment footer magic mismatch.");
        }

        var pageIndexOffset = BinaryPrimitives.ReadInt64LittleEndian(data.Slice(0, 8));
        var pageIndexLen = BinaryPrimitives.ReadInt32LittleEndian(data.Slice(8, 4));
        var filterOffset = BinaryPrimitives.ReadInt64LittleEndian(data.Slice(12, 8));
        var filterLen = BinaryPrimitives.ReadInt32LittleEndian(data.Slice(20, 4));
        var recordCount = BinaryPrimitives.ReadInt64LittleEndian(data.Slice(24, 8));
        var totalBytes = BinaryPrimitives.ReadInt64LittleEndian(data.Slice(32, 8));
        var sha256Hex = Convert.ToHexStringLower(data.Slice(40, 32));

        if (totalBytes != expectedTotalBytes || totalBytes < ColdSegmentFormat.FooterBytes)
        {
            throw new InvalidDataException(
                $"Cold segment footer TotalBytes ({totalBytes}) does not match expected manifest TotalBytes ({expectedTotalBytes}).");
        }

        var bodyEnd = totalBytes - ColdSegmentFormat.FooterBytes;
        // WP06-07: Overflow-safe range checks using subtraction instead of offset + length addition.
        if (pageIndexOffset < 0 ||
            pageIndexLen < 4 ||
            pageIndexLen > ColdSegmentFormat.MaxPageIndexBytes ||
            pageIndexOffset > bodyEnd ||
            pageIndexLen > bodyEnd - pageIndexOffset)
        {
            throw new InvalidDataException("Cold segment footer PageIndex range is out of bounds.");
        }

        if (filterLen < 0 || filterLen > ColdSegmentFormat.MaxColdFilterBytes)
        {
            throw new InvalidDataException("Cold segment footer FilterLen is out of bounds.");
        }

        var pageIndexEnd = pageIndexOffset + pageIndexLen;
        if (filterLen > 0)
        {
            if (filterOffset < pageIndexEnd ||
                filterOffset > bodyEnd ||
                filterLen > bodyEnd - filterOffset)
            {
                throw new InvalidDataException("Cold segment footer Filter range is out of bounds.");
            }
        }
        else if (filterOffset != 0)
        {
            throw new InvalidDataException("Cold segment footer FilterOffset must be 0 when FilterLen is 0.");
        }

        if (recordCount < 0)
        {
            throw new InvalidDataException($"Invalid negative ColdSegmentFooter RecordCount {recordCount}.");
        }

        return new ColdSegmentFooter(
            pageIndexOffset,
            pageIndexLen,
            filterOffset,
            filterLen,
            recordCount,
            totalBytes,
            sha256Hex);
    }

    public static ColdSegmentPageIndexEntry[] ParsePageIndex(ReadOnlySpan<byte> data, long maxPageEndOffset, long expectedRecordCount)
    {
        if (data.Length < 4)
        {
            throw new InvalidDataException("Cold segment sparse page index is truncated.");
        }

        var pageCount = BinaryPrimitives.ReadInt32LittleEndian(data[..4]);
        if (pageCount < 0)
        {
            throw new InvalidDataException($"Negative sparse page index count {pageCount}.");
        }

        var expectedBytes = 4L + ((long)pageCount * ColdSegmentFormat.PageIndexEntryBytes);
        if (data.Length != expectedBytes)
        {
            throw new InvalidDataException(
                $"Sparse page index byte length {data.Length} does not match expected {expectedBytes} for {pageCount} pages.");
        }

        var entries = pageCount == 0 ? [] : new ColdSegmentPageIndexEntry[pageCount];
        var offset = 4;
        long runningOrdinal = 0;
        long prevPageEndOffset = 0;

        for (var i = 0; i < pageCount; i++)
        {
            var fileOffset = BinaryPrimitives.ReadInt64LittleEndian(data.Slice(offset, 8));
            offset += 8;
            var compressedLen = BinaryPrimitives.ReadInt32LittleEndian(data.Slice(offset, 4));
            offset += 4;
            var uncompressedLen = BinaryPrimitives.ReadInt32LittleEndian(data.Slice(offset, 4));
            offset += 4;
            var firstOrdinal = BinaryPrimitives.ReadInt64LittleEndian(data.Slice(offset, 8));
            offset += 8;
            var recordCount = BinaryPrimitives.ReadInt32LittleEndian(data.Slice(offset, 4));
            offset += 4;

            if (fileOffset < 0 || compressedLen <= 0 || uncompressedLen <= 0 || recordCount <= 0)
            {
                throw new InvalidDataException($"Sparse page index entry {i} contains invalid non-positive dimensions.");
            }

            // WP06-07: Overflow-safe frame bounds AND strict ascending non-overlapping page offset check!
            if (compressedLen > int.MaxValue - ColdSegmentFormat.PageHeaderBytes)
            {
                throw new InvalidDataException($"Sparse page index entry {i} compressedLen overflows frame size.");
            }

            var frameLen = (long)ColdSegmentFormat.PageHeaderBytes + compressedLen;
            if (fileOffset < prevPageEndOffset ||
                fileOffset > maxPageEndOffset ||
                frameLen > maxPageEndOffset - fileOffset)
            {
                throw new InvalidDataException($"Sparse page index entry {i} overlaps prior page or extends past the page section.");
            }

            if (firstOrdinal != runningOrdinal || recordCount > long.MaxValue - runningOrdinal)
            {
                throw new InvalidDataException(
                    $"Sparse page index entry {i} has non-contiguous or overflowing FirstOrdinal {firstOrdinal} (expected {runningOrdinal}).");
            }

            entries[i] = new ColdSegmentPageIndexEntry(fileOffset, compressedLen, uncompressedLen, firstOrdinal, recordCount);
            prevPageEndOffset = fileOffset + frameLen;
            runningOrdinal += recordCount;
        }

        if (pageCount > 0 && runningOrdinal != expectedRecordCount)
        {
            throw new InvalidDataException(
                $"Sparse page index record total ({runningOrdinal}) does not match footer RecordCount ({expectedRecordCount}).");
        }

        return entries;
    }
}
