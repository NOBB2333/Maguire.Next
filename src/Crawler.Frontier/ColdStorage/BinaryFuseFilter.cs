using System.Buffers.Binary;
using System.IO.Hashing;
using System.Numerics;
using Crawler.Abstractions.Ports;

namespace Crawler.Frontier.ColdStorage;

/// <summary>
/// Immutable 3-wise Binary Fuse filter (Graf &amp; Lemire) supporting 8-bit and 16-bit fingerprints for sealed L3 cold
/// segments (TECHNICAL-SPEC.md §6.2.2, §6.2.4, P08, R10).
/// Strictly a negative-query accelerator with 0% false negatives; a positive hit MUST ALWAYS verify against exact
/// L2/L3 canonical keys and MUST NEVER be used alone to skip a task.
/// </summary>
public sealed class BinaryFuseFilter : IReadOnlySegmentFilter
{
    private const ulong Magic = 0x313046424C575243UL; // "CRWLBF01"
    private const int CurrentFormatVersion = 1;
    private const int HeaderBytes = 8 + 4 + 1 + 1 + 2 + 8 + 8 + 4 + 4 + 4; // 44 bytes
    private const int TrailerBytes = 4; // CRC-32

    /// <summary>Hard upper bound on fingerprint array slots permitted for serialization/deserialization (64M slots).</summary>
    public const int MaxAllowedArrayLength = 64 * 1024 * 1024;
    private const int MaxSeedRetriesPerSize = 64;
    private const int MaxSizeBumpRounds = 8;

    private readonly byte _bitsPerFingerprint;
    private readonly ulong _seed;
    private readonly uint _segmentLength;
    private readonly uint _segmentLengthMask;
    private readonly uint _segmentCount;
    private readonly uint _segmentCountLength;
    private readonly byte[]? _fingerprints8;
    private readonly ushort[]? _fingerprints16;

    private BinaryFuseFilter(
        byte bitsPerFingerprint,
        ulong seed,
        long keyCount,
        uint segmentLength,
        uint segmentCount,
        byte[]? fingerprints8,
        ushort[]? fingerprints16)
    {
        _bitsPerFingerprint = bitsPerFingerprint;
        _seed = seed;
        KeyCount = keyCount;
        _segmentLength = segmentLength;
        _segmentLengthMask = segmentLength == 0 ? 0 : segmentLength - 1;
        _segmentCount = segmentCount;
        _segmentCountLength = checked(segmentCount * segmentLength);
        _fingerprints8 = fingerprints8;
        _fingerprints16 = fingerprints16;
    }

    /// <inheritdoc />
    public int FormatVersion => CurrentFormatVersion;

    /// <inheritdoc />
    public long KeyCount { get; }

    /// <summary>Gets the configured fingerprint bit width (8 or 16).</summary>
    public int BitsPerFingerprint => _bitsPerFingerprint;

    /// <summary>Gets the number of fingerprint array slots allocated by this immutable filter.</summary>
    public int ArrayLength => _bitsPerFingerprint == 8
        ? (_fingerprints8?.Length ?? 0)
        : (_fingerprints16?.Length ?? 0);

    /// <summary>Gets the raw fingerprint backing storage size in bytes.</summary>
    public long FingerprintBytes => (long)ArrayLength * (_bitsPerFingerprint / 8);

    /// <inheritdoc />
    public double TargetFalsePositiveRate => _bitsPerFingerprint == 8
        ? 1.0 / 256.0
        : 1.0 / 65536.0;

    /// <summary>
    /// Builds an immutable 16-bit (default, theoretical FP ~0.0015% &lt;= 0.1%) or 8-bit Binary Fuse filter
    /// over <paramref name="keys"/> with deterministic peeling and guaranteed 0% false negatives.
    /// </summary>
    public static BinaryFuseFilter Build(
        ReadOnlySpan<ulong> keys,
        int bitsPerFingerprint = 16,
        ulong initialSeed = 0x517cc1b727220a95UL)
    {
        if (bitsPerFingerprint is not (8 or 16))
        {
            throw new ArgumentOutOfRangeException(
                nameof(bitsPerFingerprint),
                bitsPerFingerprint,
                "BinaryFuseFilter supports only 8-bit or 16-bit fingerprints.");
        }

        if (keys.IsEmpty)
        {
            return new BinaryFuseFilter(
                (byte)bitsPerFingerprint,
                initialSeed,
                keyCount: 0,
                segmentLength: 0,
                segmentCount: 0,
                fingerprints8: bitsPerFingerprint == 8 ? [] : null,
                fingerprints16: bitsPerFingerprint == 16 ? [] : null);
        }

        // Sort and deduplicate input keys deterministically so duplicate 64-bit hashes cannot block peeling.
        var unique = keys.ToArray();
        Array.Sort(unique);
        var uniqueCount = 1;
        for (var i = 1; i < unique.Length; i++)
        {
            if (unique[i] != unique[uniqueCount - 1])
            {
                unique[uniqueCount++] = unique[i];
            }
        }

        var uniqueSpan = unique.AsSpan(0, uniqueCount);
        var baseSegmentLength = CalculateSegmentLength(uniqueCount);
        var baseSizeFactor = CalculateSizeFactor(uniqueCount);
        var seed = initialSeed;

        for (var round = 0; round < MaxSizeBumpRounds; round++)
        {
            var sizeFactor = baseSizeFactor * Math.Pow(1.25, round);
            var segmentLength = baseSegmentLength;
            var capacity = Math.Max(uniqueCount + 3, (int)Math.Ceiling(uniqueCount * sizeFactor));
            var segmentCount = Math.Max(1, ((capacity + segmentLength - 1) / segmentLength) - 2);
            var arrayLength = checked((segmentCount + 2) * segmentLength);

            var t2Count = new int[arrayLength];
            var t2Hash = new ulong[arrayLength];
            var alone = new uint[arrayLength];
            var reverseOrder = new ulong[uniqueCount];
            var reverseH = new byte[uniqueCount];
            var segmentLengthU = (uint)segmentLength;
            var segmentLengthMaskU = segmentLengthU - 1;
            var segmentCountU = (uint)segmentCount;
            var segmentCountLengthU = checked(segmentCountU * segmentLengthU);

            for (var attempt = 0; attempt < MaxSeedRetriesPerSize; attempt++)
            {
                if (attempt > 0)
                {
                    Array.Clear(t2Count);
                    Array.Clear(t2Hash);
                }

                for (var i = 0; i < uniqueSpan.Length; i++)
                {
                    var h = HashWithSeed(uniqueSpan[i], seed);
                    var (h0, h1, h2) = ComputeLocations(h, segmentLengthU, segmentLengthMaskU, segmentCountLengthU);
                    t2Count[h0]++;
                    t2Hash[h0] ^= h;
                    t2Count[h1]++;
                    t2Hash[h1] ^= h;
                    t2Count[h2]++;
                    t2Hash[h2] ^= h;
                }

                var aloneSize = 0;
                for (var i = 0; i < arrayLength; i++)
                {
                    if (t2Count[i] == 1)
                    {
                        alone[aloneSize++] = (uint)i;
                    }
                }

                var reverseCount = 0;
                while (aloneSize > 0)
                {
                    var index = alone[--aloneSize];
                    if (t2Count[index] == 0)
                    {
                        continue;
                    }

                    var h = t2Hash[index];
                    var (h0, h1, h2) = ComputeLocations(h, segmentLengthU, segmentLengthMaskU, segmentCountLengthU);

                    byte found;
                    if (index == h0)
                    {
                        found = 0;
                    }
                    else if (index == h1)
                    {
                        found = 1;
                    }
                    else
                    {
                        found = 2;
                    }

                    reverseOrder[reverseCount] = h;
                    reverseH[reverseCount] = found;
                    reverseCount++;

                    t2Hash[h0] ^= h;
                    if (--t2Count[h0] == 1)
                    {
                        alone[aloneSize++] = h0;
                    }

                    t2Hash[h1] ^= h;
                    if (--t2Count[h1] == 1)
                    {
                        alone[aloneSize++] = h1;
                    }

                    t2Hash[h2] ^= h;
                    if (--t2Count[h2] == 1)
                    {
                        alone[aloneSize++] = h2;
                    }
                }

                if (reverseCount == uniqueCount)
                {
                    if (bitsPerFingerprint == 8)
                    {
                        var fp8 = new byte[arrayLength];
                        for (var k = reverseCount - 1; k >= 0; k--)
                        {
                            var h = reverseOrder[k];
                            var found = reverseH[k];
                            var (h0, h1, h2) = ComputeLocations(h, segmentLengthU, segmentLengthMaskU, segmentCountLengthU);
                            var fp = ComputeFingerprint8(h);
                            if (found == 0)
                            {
                                fp8[h0] = (byte)(fp ^ fp8[h1] ^ fp8[h2]);
                            }
                            else if (found == 1)
                            {
                                fp8[h1] = (byte)(fp ^ fp8[h0] ^ fp8[h2]);
                            }
                            else
                            {
                                fp8[h2] = (byte)(fp ^ fp8[h0] ^ fp8[h1]);
                            }
                        }

                        return new BinaryFuseFilter(
                            8,
                            seed,
                            uniqueCount,
                            segmentLengthU,
                            segmentCountU,
                            fp8,
                            fingerprints16: null);
                    }
                    else
                    {
                        var fp16 = new ushort[arrayLength];
                        for (var k = reverseCount - 1; k >= 0; k--)
                        {
                            var h = reverseOrder[k];
                            var found = reverseH[k];
                            var (h0, h1, h2) = ComputeLocations(h, segmentLengthU, segmentLengthMaskU, segmentCountLengthU);
                            var fp = ComputeFingerprint16(h);
                            if (found == 0)
                            {
                                fp16[h0] = (ushort)(fp ^ fp16[h1] ^ fp16[h2]);
                            }
                            else if (found == 1)
                            {
                                fp16[h1] = (ushort)(fp ^ fp16[h0] ^ fp16[h2]);
                            }
                            else
                            {
                                fp16[h2] = (ushort)(fp ^ fp16[h0] ^ fp16[h1]);
                            }
                        }

                        return new BinaryFuseFilter(
                            16,
                            seed,
                            uniqueCount,
                            segmentLengthU,
                            segmentCountU,
                            fingerprints8: null,
                            fp16);
                    }
                }

                seed = Mix64(seed + 0x9e3779b97f4a7c15UL);
            }
        }

        throw new InvalidOperationException("BinaryFuseFilter construction failed to converge after maximum seed and sizing retries.");
    }

    /// <summary>Builds a <see cref="BinaryFuseFilter"/> from exact 128-bit <see cref="Abstractions.Identifiers.DedupKey.Fingerprint128"/> values.</summary>
    public static BinaryFuseFilter BuildFromFingerprints(
        ReadOnlySpan<UInt128> fingerprints128,
        int bitsPerFingerprint = 16,
        ulong initialSeed = 0x517cc1b727220a95UL)
    {
        if (fingerprints128.IsEmpty)
        {
            return Build(ReadOnlySpan<ulong>.Empty, bitsPerFingerprint, initialSeed);
        }

        var keys = new ulong[fingerprints128.Length];
        for (var i = 0; i < fingerprints128.Length; i++)
        {
            keys[i] = HashKey(fingerprints128[i]);
        }

        return Build(keys, bitsPerFingerprint, initialSeed);
    }

    /// <summary>Maps a 128-bit canonical fingerprint deterministically to a 64-bit filter key.</summary>
    public static ulong HashKey(UInt128 fingerprint128)
    {
        Span<byte> bytes = stackalloc byte[16];
        BinaryPrimitives.WriteUInt64LittleEndian(bytes[..8], (ulong)(fingerprint128 >> 64));
        BinaryPrimitives.WriteUInt64LittleEndian(bytes[8..16], (ulong)fingerprint128);
        return XxHash64.HashToUInt64(bytes);
    }

    /// <summary>Hashes raw canonical key bytes deterministically to a 64-bit filter key using <see cref="XxHash64"/>.</summary>
    public static ulong HashKey(ReadOnlySpan<byte> canonicalKeyBytes) =>
        XxHash64.HashToUInt64(canonicalKeyBytes);

    /// <summary>
    /// Tests probable membership for <paramref name="key"/> in O(1) time with zero allocations.
    /// Returns <see langword="false"/> ONLY when <paramref name="key"/> is guaranteed absent;
    /// a <see langword="true"/> return MUST fall through to exact L2/L3 canonical verification (R10, P08).
    /// </summary>
    public bool MightContain(ulong key)
    {
        if (KeyCount == 0)
        {
            return false;
        }

        var h = HashWithSeed(key, _seed);
        var (h0, h1, h2) = ComputeLocations(h, _segmentLength, _segmentLengthMask, _segmentCountLength);

        if (_bitsPerFingerprint == 8)
        {
            var fp = ComputeFingerprint8(h);
            var arr = _fingerprints8!;
            return (byte)(arr[h0] ^ arr[h1] ^ arr[h2]) == fp;
        }
        else
        {
            var fp = ComputeFingerprint16(h);
            var arr = _fingerprints16!;
            return (ushort)(arr[h0] ^ arr[h1] ^ arr[h2]) == fp;
        }
    }

    /// <inheritdoc />
    public bool MightContain(UInt128 fingerprint128) => MightContain(HashKey(fingerprint128));

    /// <summary>Serializes this filter into a portable little-endian binary payload with magic, version, and CRC-32.</summary>
    public byte[] Serialize()
    {
        var arrayLen = ArrayLength;
        var payloadBytes = checked(arrayLen * (_bitsPerFingerprint / 8));
        var totalLength = checked(HeaderBytes + payloadBytes + TrailerBytes);
        var buffer = new byte[totalLength];
        var span = buffer.AsSpan();

        BinaryPrimitives.WriteUInt64LittleEndian(span[..8], Magic);
        BinaryPrimitives.WriteInt32LittleEndian(span[8..12], CurrentFormatVersion);
        span[12] = _bitsPerFingerprint;
        span[13] = 0; // flags
        BinaryPrimitives.WriteUInt16LittleEndian(span[14..16], 0); // reserved
        BinaryPrimitives.WriteUInt64LittleEndian(span[16..24], _seed);
        BinaryPrimitives.WriteInt64LittleEndian(span[24..32], KeyCount);
        BinaryPrimitives.WriteUInt32LittleEndian(span[32..36], _segmentLength);
        BinaryPrimitives.WriteUInt32LittleEndian(span[36..40], _segmentCount);
        BinaryPrimitives.WriteInt32LittleEndian(span[40..44], arrayLen);

        var offset = HeaderBytes;
        if (_bitsPerFingerprint == 8)
        {
            if (arrayLen > 0)
            {
                _fingerprints8.AsSpan().CopyTo(span.Slice(offset, arrayLen));
                offset += arrayLen;
            }
        }
        else
        {
            var arr = _fingerprints16!;
            for (var i = 0; i < arr.Length; i++)
            {
                BinaryPrimitives.WriteUInt16LittleEndian(span.Slice(offset, 2), arr[i]);
                offset += 2;
            }
        }

        var crc = Crc32.HashToUInt32(span[..offset]);
        BinaryPrimitives.WriteUInt32LittleEndian(span.Slice(offset, 4), crc);
        return buffer;
    }

    /// <summary>Deserializes and cryptographically/structurally validates a <see cref="BinaryFuseFilter"/> payload.</summary>
    public static BinaryFuseFilter Deserialize(ReadOnlySpan<byte> data)
    {
        if (data.Length < HeaderBytes + TrailerBytes)
        {
            throw new InvalidDataException("BinaryFuseFilter payload is truncated.");
        }

        var magic = BinaryPrimitives.ReadUInt64LittleEndian(data[..8]);
        if (magic != Magic)
        {
            throw new InvalidDataException("BinaryFuseFilter magic header mismatch.");
        }

        var version = BinaryPrimitives.ReadInt32LittleEndian(data[8..12]);
        if (version != CurrentFormatVersion)
        {
            throw new InvalidDataException($"Unsupported BinaryFuseFilter format version {version}.");
        }

        var bits = data[12];
        if (bits is not (8 or 16))
        {
            throw new InvalidDataException($"Unsupported BinaryFuseFilter fingerprint width {bits}.");
        }

        var seed = BinaryPrimitives.ReadUInt64LittleEndian(data[16..24]);
        var keyCount = BinaryPrimitives.ReadInt64LittleEndian(data[24..32]);
        var segmentLength = BinaryPrimitives.ReadUInt32LittleEndian(data[32..36]);
        var segmentCount = BinaryPrimitives.ReadUInt32LittleEndian(data[36..40]);
        var arrayLen = BinaryPrimitives.ReadInt32LittleEndian(data[40..44]);

        if (keyCount < 0)
        {
            throw new InvalidDataException($"Invalid negative BinaryFuseFilter keyCount {keyCount}.");
        }

        if (arrayLen < 0 || arrayLen > MaxAllowedArrayLength)
        {
            throw new InvalidDataException($"BinaryFuseFilter arrayLength {arrayLen} is out of valid bounds.");
        }

        if (keyCount == 0)
        {
            if (segmentLength != 0 || segmentCount != 0 || arrayLen != 0)
            {
                throw new InvalidDataException("Empty BinaryFuseFilter must have zero segmentLength, segmentCount, and arrayLength.");
            }
        }
        else
        {
            if (segmentLength < 2 || !BitOperations.IsPow2(segmentLength) || segmentCount == 0)
            {
                throw new InvalidDataException("Non-empty BinaryFuseFilter has invalid power-of-two segmentLength or zero segmentCount.");
            }

            var expectedArrayLenLong = ((long)segmentCount + 2L) * segmentLength;
            if (expectedArrayLenLong != arrayLen)
            {
                throw new InvalidDataException(
                    $"BinaryFuseFilter arrayLength {arrayLen} does not equal (segmentCount + 2) * segmentLength ({expectedArrayLenLong}).");
            }
        }

        var expectedTotalLengthLong = (long)HeaderBytes + ((long)arrayLen * (bits / 8)) + TrailerBytes;
        if (data.Length != expectedTotalLengthLong)
        {
            throw new InvalidDataException(
                $"BinaryFuseFilter payload length {data.Length} does not match expected length {expectedTotalLengthLong}.");
        }

        var payloadEnd = data.Length - TrailerBytes;
        var storedCrc = BinaryPrimitives.ReadUInt32LittleEndian(data.Slice(payloadEnd, 4));
        var computedCrc = Crc32.HashToUInt32(data[..payloadEnd]);
        if (storedCrc != computedCrc)
        {
            throw new InvalidDataException("BinaryFuseFilter CRC-32 checksum mismatch.");
        }

        if (bits == 8)
        {
            var fp8 = arrayLen == 0 ? [] : data.Slice(HeaderBytes, arrayLen).ToArray();
            return new BinaryFuseFilter(8, seed, keyCount, segmentLength, segmentCount, fp8, fingerprints16: null);
        }
        else
        {
            var fp16 = arrayLen == 0 ? [] : new ushort[arrayLen];
            var offset = HeaderBytes;
            for (var i = 0; i < arrayLen; i++)
            {
                fp16[i] = BinaryPrimitives.ReadUInt16LittleEndian(data.Slice(offset, 2));
                offset += 2;
            }

            return new BinaryFuseFilter(16, seed, keyCount, segmentLength, segmentCount, fingerprints8: null, fp16);
        }
    }

    private static int CalculateSegmentLength(int size)
    {
        if (size <= 2)
        {
            return 4;
        }

        var log = (int)Math.Floor((Math.Log(size) / Math.Log(3.33)) + 2.25);
        return 1 << Math.Clamp(log, 2, 18);
    }

    private static double CalculateSizeFactor(int size)
    {
        if (size <= 2)
        {
            return 2.0;
        }

        return Math.Max(1.125, 0.875 + (0.25 * Math.Log(1_000_000.0) / Math.Log(size)));
    }

    private static ulong HashWithSeed(ulong key, ulong seed) => Mix64(unchecked(key + seed));

    private static ulong Mix64(ulong k)
    {
        k ^= k >> 33;
        k = unchecked(k * 0xff51afd7ed558ccdUL);
        k ^= k >> 33;
        k = unchecked(k * 0xc4ceb9fe1a85ec53UL);
        k ^= k >> 33;
        return k;
    }

    private static (uint H0, uint H1, uint H2) ComputeLocations(
        ulong hash,
        uint segmentLength,
        uint segmentLengthMask,
        uint segmentCountLength)
    {
        var hi = Math.BigMul(hash, segmentCountLength, out _);
        var h0 = (uint)hi;
        var h1 = h0 + segmentLength;
        var h2 = h1 + segmentLength;
        h1 ^= (uint)((hash >> 18) & segmentLengthMask);
        h2 ^= (uint)(hash & segmentLengthMask);
        return (h0, h1, h2);
    }

    private static byte ComputeFingerprint8(ulong hash) => (byte)Mix64(hash);

    private static ushort ComputeFingerprint16(ulong hash) => (ushort)Mix64(hash);
}
