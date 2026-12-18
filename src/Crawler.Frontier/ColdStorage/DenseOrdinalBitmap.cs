using System.Buffers.Binary;
using System.IO.Hashing;
using System.Numerics;

namespace Crawler.Frontier.ColdStorage;

/// <summary>
/// Compact exact bitset strictly scoped to dense L3 segment-local ordinals <c>[0, OrdinalCount)</c>
/// (TECHNICAL-SPEC.md §6.2.2–§6.2.3, P06, W13).
/// For 100,000,000 dense ordinals, raw bit storage is 12,500,000 bytes (~11.92 MiB &lt;= 16 MiB).
/// MUST NEVER be passed off as arbitrary-key or sparse global-ID deduplication.
/// </summary>
public sealed class DenseOrdinalBitmap
{
    private const ulong Magic = 0x314D424F4C575243UL; // "CRWLOBM1"
    private const int FormatVersion = 1;
    private const int HeaderBytes = 8 + 4 + 8; // magic + version + ordinalCount
    private const int TrailerBytes = 4; // crc32

    private readonly ulong[] _words;

    /// <summary>
    /// Initializes an empty <see cref="DenseOrdinalBitmap"/> covering dense ordinals <c>[0, ordinalCount)</c>.
    /// </summary>
    /// <param name="ordinalCount">Total dense ordinals in the segment (&gt;= 0).</param>
    public DenseOrdinalBitmap(long ordinalCount)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(ordinalCount);
        var wordCount = ordinalCount == 0 ? 0 : checked((int)((ordinalCount + 63L) / 64L));
        OrdinalCount = ordinalCount;
        _words = wordCount == 0 ? [] : new ulong[wordCount];
    }

    private DenseOrdinalBitmap(long ordinalCount, ulong[] words)
    {
        OrdinalCount = ordinalCount;
        _words = words;
    }

    /// <summary>Gets the exclusive upper bound of valid dense ordinals (<c>[0, OrdinalCount)</c>).</summary>
    public long OrdinalCount { get; }

    /// <summary>Gets the exact backing bitset storage size in bytes (<c>ceil(OrdinalCount / 64) * 8</c>).</summary>
    public long ByteLength => (long)_words.Length * sizeof(ulong);

    /// <summary>
    /// Marks dense <paramref name="ordinal"/> as set.
    /// Returns <see langword="true"/> if the bit transitioned from 0 to 1; <see langword="false"/> if already set.
    /// </summary>
    public bool Set(long ordinal)
    {
        ValidateOrdinal(ordinal);
        var wordIndex = (int)(ordinal >> 6);
        var mask = 1UL << (int)(ordinal & 63);
        var prev = _words[wordIndex];
        if ((prev & mask) != 0)
        {
            return false;
        }

        _words[wordIndex] = prev | mask;
        return true;
    }

    /// <summary>
    /// Clears dense <paramref name="ordinal"/>.
    /// Returns <see langword="true"/> if the bit transitioned from 1 to 0; <see langword="false"/> if already clear.
    /// </summary>
    public bool Clear(long ordinal)
    {
        ValidateOrdinal(ordinal);
        var wordIndex = (int)(ordinal >> 6);
        var mask = 1UL << (int)(ordinal & 63);
        var prev = _words[wordIndex];
        if ((prev & mask) == 0)
        {
            return false;
        }

        _words[wordIndex] = prev & ~mask;
        return true;
    }

    /// <summary>
    /// Checks whether dense <paramref name="ordinal"/> is set in O(1) time with zero allocations.
    /// </summary>
    public bool Contains(long ordinal)
    {
        ValidateOrdinal(ordinal);
        var wordIndex = (int)(ordinal >> 6);
        var mask = 1UL << (int)(ordinal & 63);
        return (_words[wordIndex] & mask) != 0;
    }

    /// <summary>Counts the exact number of set bits across <c>[0, OrdinalCount)</c> using hardware popcount.</summary>
    public long CountSetBits()
    {
        long total = 0;
        var words = _words;
        for (var i = 0; i < words.Length; i++)
        {
            total += BitOperations.PopCount(words[i]);
        }

        return total;
    }

    /// <summary>Clears every bit in the bitmap.</summary>
    public void ClearAll() => Array.Clear(_words);

    /// <summary>Serializes this bitmap into a portable little-endian binary payload protected by CRC-32.</summary>
    public byte[] Serialize()
    {
        var payloadByteLength = checked(_words.Length * sizeof(ulong));
        var totalLength = checked(HeaderBytes + payloadByteLength + TrailerBytes);
        var buffer = new byte[totalLength];
        var span = buffer.AsSpan();

        BinaryPrimitives.WriteUInt64LittleEndian(span[..8], Magic);
        BinaryPrimitives.WriteInt32LittleEndian(span[8..12], FormatVersion);
        BinaryPrimitives.WriteInt64LittleEndian(span[12..20], OrdinalCount);

        var offset = HeaderBytes;
        for (var i = 0; i < _words.Length; i++)
        {
            BinaryPrimitives.WriteUInt64LittleEndian(span.Slice(offset, 8), _words[i]);
            offset += 8;
        }

        var crc = Crc32.HashToUInt32(span[..offset]);
        BinaryPrimitives.WriteUInt32LittleEndian(span.Slice(offset, 4), crc);
        return buffer;
    }

    /// <summary>Deserializes and validates a portable <see cref="DenseOrdinalBitmap"/> payload.</summary>
    public static DenseOrdinalBitmap Deserialize(ReadOnlySpan<byte> data)
    {
        if (data.Length < HeaderBytes + TrailerBytes)
        {
            throw new InvalidDataException("DenseOrdinalBitmap payload is truncated.");
        }

        var magic = BinaryPrimitives.ReadUInt64LittleEndian(data[..8]);
        if (magic != Magic)
        {
            throw new InvalidDataException("DenseOrdinalBitmap magic header mismatch.");
        }

        var version = BinaryPrimitives.ReadInt32LittleEndian(data[8..12]);
        if (version != FormatVersion)
        {
            throw new InvalidDataException($"Unsupported DenseOrdinalBitmap format version {version}.");
        }

        var ordinalCount = BinaryPrimitives.ReadInt64LittleEndian(data[12..20]);
        if (ordinalCount < 0)
        {
            throw new InvalidDataException($"Invalid negative DenseOrdinalBitmap ordinalCount {ordinalCount}.");
        }

        // WP06-07: Overflow-safe validation against crafted huge ordinalCount (e.g. long.MaxValue).
        var payloadBytesAvailable = data.Length - HeaderBytes - TrailerBytes;
        if (payloadBytesAvailable < 0 || (payloadBytesAvailable % sizeof(ulong)) != 0)
        {
            throw new InvalidDataException("DenseOrdinalBitmap payload byte alignment is invalid.");
        }

        var wordCountU = ordinalCount == 0 ? 0UL : (((ulong)ordinalCount + 63UL) / 64UL);
        if (wordCountU > (ulong)(payloadBytesAvailable / sizeof(ulong)))
        {
            throw new InvalidDataException(
                $"DenseOrdinalBitmap ordinalCount ({ordinalCount}) exceeds available payload size ({payloadBytesAvailable} bytes).");
        }

        var expectedWordCount = (int)wordCountU;
        var expectedTotalLength = HeaderBytes + (expectedWordCount * sizeof(ulong)) + TrailerBytes;
        if (data.Length != expectedTotalLength)
        {
            throw new InvalidDataException(
                $"DenseOrdinalBitmap payload length {data.Length} does not match expected length {expectedTotalLength}.");
        }

        var payloadEnd = data.Length - TrailerBytes;
        var storedCrc = BinaryPrimitives.ReadUInt32LittleEndian(data.Slice(payloadEnd, 4));
        var computedCrc = Crc32.HashToUInt32(data[..payloadEnd]);
        if (storedCrc != computedCrc)
        {
            throw new InvalidDataException("DenseOrdinalBitmap CRC-32 checksum mismatch.");
        }

        var words = expectedWordCount == 0 ? [] : new ulong[expectedWordCount];
        var offset = HeaderBytes;
        for (var i = 0; i < words.Length; i++)
        {
            words[i] = BinaryPrimitives.ReadUInt64LittleEndian(data.Slice(offset, 8));
            offset += 8;
        }

        // Reject dirty out-of-range tail bits in the final word so CountSetBits remains exact.
        var remainderBits = (int)(ordinalCount & 63);
        if (remainderBits != 0 && words.Length > 0)
        {
            var validMask = (1UL << remainderBits) - 1UL;
            if ((words[^1] & ~validMask) != 0)
            {
                throw new InvalidDataException("DenseOrdinalBitmap contains set bits beyond OrdinalCount.");
            }
        }

        return new DenseOrdinalBitmap(ordinalCount, words);
    }

    private void ValidateOrdinal(long ordinal)
    {
        if ((ulong)ordinal >= (ulong)OrdinalCount)
        {
            throw new ArgumentOutOfRangeException(
                nameof(ordinal),
                ordinal,
                $"Ordinal must be in [0, {OrdinalCount}).");
        }
    }
}
