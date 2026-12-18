using System.Buffers;
using System.Buffers.Binary;
using System.Globalization;
using System.Security.Cryptography;
using System.Text;
using Crawler.Abstractions.Assets;

namespace Crawler.Assets.Packing;

/// <summary>
/// Random-access reader for immutable asset packs performing strictly bounded <see cref="IObjectStore.GetRangeAsync"/>
/// byte-range lookups with zero full-pack read or decompression, plus per-entry SHA-256 tamper verification
/// (TECHNICAL-SPEC.md §12.5.1).
/// </summary>
public static class AssetPackReader
{
    /// <summary>Hard safety ceiling on sparse index byte length allocated when reading untrusted pack footers (64 MiB).</summary>
    public const int MaxIndexBytes = 64 * 1024 * 1024;

    private const int MinSerializedEntryBytes = 4 + 1 + 8 + 4 + AssetPackFormat.Sha256ByteLength + 1;
    private const int FixedEntryEnvelopeBytes = 4 + 8 + 4 + AssetPackFormat.Sha256ByteLength + 1;

    private static readonly Encoding StrictUtf8 = new UTF8Encoding(encoderShouldEmitUTF8Identifier: false, throwOnInvalidBytes: true);
    /// <summary>
    /// Reads ONLY <c>[entry.Offset, entry.Offset + entry.Length)</c> via <see cref="IObjectStore.GetRangeAsync"/>
    /// and verifies the entry's SHA-256 digest before returning its bytes.
    /// </summary>
    public static async ValueTask<byte[]> ReadEntryAsync(
        IObjectStore store,
        ObjectKey packKey,
        PackIndexEntry entry,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(store);
        ArgumentNullException.ThrowIfNull(packKey);
        ArgumentNullException.ThrowIfNull(entry);
        ArgumentOutOfRangeException.ThrowIfNegative(entry.Offset);
        ArgumentOutOfRangeException.ThrowIfNegative(entry.Length);
        ct.ThrowIfCancellationRequested();

        if (entry.Codec != AssetPackCodec.Raw)
        {
            throw new ObjectStoreException(
                ObjectStoreErrorKind.UnsupportedOperation,
                $"Unsupported AssetPackCodec '{entry.Codec}' for entry '{entry.KeyId}'.");
        }

        if (entry.Length == 0)
        {
            var emptySha = Convert.ToHexStringLower(SHA256.HashData([]));
            VerifySha256(entry.Sha256Hex, emptySha, entry.KeyId);
            return [];
        }

        await using var rangeStream = await store.GetRangeAsync(packKey, entry.Offset, entry.Length, ct)
            .ConfigureAwait(false);

        var payload = new byte[entry.Length];
        await ReadExactlyAsync(rangeStream, payload, ct).ConfigureAwait(false);

        var actualSha = Convert.ToHexStringLower(SHA256.HashData(payload));
        VerifySha256(entry.Sha256Hex, actualSha, entry.KeyId);

        return payload;
    }

    /// <summary>
    /// Reads ONLY the 64-byte footer and sparse index region of a sealed pack via <see cref="IObjectStore.GetRangeAsync"/>
    /// without reading any object payload bytes.
    /// </summary>
    public static async ValueTask<IReadOnlyList<PackIndexEntry>> ReadIndexAsync(
        IObjectStore store,
        ObjectKey packKey,
        string packId,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(store);
        ArgumentNullException.ThrowIfNull(packKey);
        ArgumentException.ThrowIfNullOrWhiteSpace(packId);
        ct.ThrowIfCancellationRequested();

        var head = await store.HeadAsync(packKey, ct).ConfigureAwait(false)
            ?? throw new ObjectStoreException(
                ObjectStoreErrorKind.NotFound,
                $"Asset pack '{packKey.FullObjectPath}' does not exist in store '{store.StoreId}'.");

        if (head.SizeBytes < AssetPackFormat.HeaderSizeBytes + AssetPackFormat.FooterSizeBytes)
        {
            throw new ObjectStoreException(
                ObjectStoreErrorKind.ChecksumMismatch,
                $"Asset pack '{packKey.FullObjectPath}' is truncated ({head.SizeBytes} bytes).");
        }

        var footerOffset = head.SizeBytes - AssetPackFormat.FooterSizeBytes;
        var footer = new byte[AssetPackFormat.FooterSizeBytes];
        await using (var footerStream = await store.GetRangeAsync(packKey, footerOffset, AssetPackFormat.FooterSizeBytes, ct)
            .ConfigureAwait(false))
        {
            await ReadExactlyAsync(footerStream, footer, ct).ConfigureAwait(false);
        }

        if (!footer.AsSpan(56, 8).SequenceEqual(AssetPackFormat.FooterMagic))
        {
            throw new ObjectStoreException(
                ObjectStoreErrorKind.ChecksumMismatch,
                $"Asset pack '{packKey.FullObjectPath}' footer magic mismatch.");
        }

        var version = BinaryPrimitives.ReadUInt32LittleEndian(footer.AsSpan(48, 4));
        if (version != AssetPackFormat.CurrentVersion)
        {
            throw new ObjectStoreException(
                ObjectStoreErrorKind.UnsupportedOperation,
                string.Create(CultureInfo.InvariantCulture, $"Unsupported asset pack version {version}."));
        }

        var indexOffset = BinaryPrimitives.ReadInt64LittleEndian(footer.AsSpan(0, 8));
        var indexLength = BinaryPrimitives.ReadInt32LittleEndian(footer.AsSpan(8, 4));
        var expectedEntryCount = BinaryPrimitives.ReadInt32LittleEndian(footer.AsSpan(12, 4));

        var maxAllowedIndexSpan = footerOffset - AssetPackFormat.HeaderSizeBytes;
        if (indexLength <= 0 ||
            indexLength > MaxIndexBytes ||
            indexLength > maxAllowedIndexSpan ||
            indexOffset < AssetPackFormat.HeaderSizeBytes ||
            indexOffset > footerOffset - indexLength ||
            indexOffset + indexLength != footerOffset)
        {
            throw new ObjectStoreException(
                ObjectStoreErrorKind.ChecksumMismatch,
                $"Asset pack '{packKey.FullObjectPath}' has corrupted index bounds.");
        }

        var indexBytes = new byte[indexLength];
        await using (var indexStream = await store.GetRangeAsync(packKey, indexOffset, indexLength, ct)
            .ConfigureAwait(false))
        {
            await ReadExactlyAsync(indexStream, indexBytes, ct).ConfigureAwait(false);
        }

        return ParseSparseIndex(packId, indexBytes, expectedEntryCount, indexOffset);
    }

    /// <summary>
    /// Verifies the full pack header magic/version, footer magic/version, and whole-pack SHA-256 digest stored in the footer.
    /// </summary>
    public static async ValueTask VerifyPackIntegrityAsync(
        IObjectStore store,
        ObjectKey packKey,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(store);
        ArgumentNullException.ThrowIfNull(packKey);
        ct.ThrowIfCancellationRequested();

        var head = await store.HeadAsync(packKey, ct).ConfigureAwait(false)
            ?? throw new ObjectStoreException(
                ObjectStoreErrorKind.NotFound,
                $"Asset pack '{packKey.FullObjectPath}' was not found.");

        if (head.SizeBytes < AssetPackFormat.HeaderSizeBytes + AssetPackFormat.FooterSizeBytes)
        {
            throw new ObjectStoreException(
                ObjectStoreErrorKind.ChecksumMismatch,
                $"Asset pack '{packKey.FullObjectPath}' is smaller than minimum valid pack size.");
        }

        var bodyLength = head.SizeBytes - AssetPackFormat.FooterSizeBytes;
        using var hasher = IncrementalHash.CreateHash(HashAlgorithmName.SHA256);
        var buffer = ArrayPool<byte>.Shared.Rent(64 * 1024);

        try
        {
            await using var fullStream = await store.GetRangeAsync(packKey, 0, head.SizeBytes, ct).ConfigureAwait(false);

            // WP05-09: Always read the 16-byte header via ReadExactlyAsync so short-read streams (even 1-byte chunks) succeed cleanly.
            var header = new byte[AssetPackFormat.HeaderSizeBytes];
            await ReadExactlyAsync(fullStream, header, ct).ConfigureAwait(false);
            if (!header.AsSpan(0, 8).SequenceEqual(AssetPackFormat.HeaderMagic))
            {
                throw new ObjectStoreException(
                    ObjectStoreErrorKind.ChecksumMismatch,
                    $"Asset pack '{packKey.FullObjectPath}' header magic mismatch.");
            }

            var headerVersion = BinaryPrimitives.ReadUInt32LittleEndian(header.AsSpan(8, 4));
            if (headerVersion != AssetPackFormat.CurrentVersion)
            {
                throw new ObjectStoreException(
                    ObjectStoreErrorKind.UnsupportedOperation,
                    string.Create(CultureInfo.InvariantCulture, $"Unsupported asset pack header version {headerVersion}."));
            }

            hasher.AppendData(header, 0, header.Length);
            long remainingBody = bodyLength - AssetPackFormat.HeaderSizeBytes;

            while (remainingBody > 0)
            {
                var toRead = (int)Math.Min(buffer.Length, remainingBody);
                var read = await fullStream.ReadAsync(buffer.AsMemory(0, toRead), ct).ConfigureAwait(false);
                if (read == 0)
                {
                    throw new ObjectStoreException(
                        ObjectStoreErrorKind.ChecksumMismatch,
                        $"Unexpected EOF while verifying asset pack '{packKey.FullObjectPath}'.");
                }

                hasher.AppendData(buffer, 0, read);
                remainingBody -= read;
            }

            var footer = new byte[AssetPackFormat.FooterSizeBytes];
            await ReadExactlyAsync(fullStream, footer, ct).ConfigureAwait(false);

            if (!footer.AsSpan(56, 8).SequenceEqual(AssetPackFormat.FooterMagic))
            {
                throw new ObjectStoreException(
                    ObjectStoreErrorKind.ChecksumMismatch,
                    $"Asset pack '{packKey.FullObjectPath}' footer magic mismatch.");
            }

            var footerVersion = BinaryPrimitives.ReadUInt32LittleEndian(footer.AsSpan(48, 4));
            if (footerVersion != AssetPackFormat.CurrentVersion)
            {
                throw new ObjectStoreException(
                    ObjectStoreErrorKind.UnsupportedOperation,
                    string.Create(CultureInfo.InvariantCulture, $"Unsupported asset pack footer version {footerVersion}."));
            }

            var expectedDigest = footer.AsSpan(16, AssetPackFormat.Sha256ByteLength);
            var actualDigest = hasher.GetHashAndReset();
            if (!CryptographicOperations.FixedTimeEquals(expectedDigest, actualDigest))
            {
                throw new ObjectStoreException(
                    ObjectStoreErrorKind.ChecksumMismatch,
                    $"Asset pack '{packKey.FullObjectPath}' footer SHA-256 integrity check failed.");
            }
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(buffer);
        }
    }

    private static IReadOnlyList<PackIndexEntry> ParseSparseIndex(
        string packId,
        ReadOnlySpan<byte> indexBytes,
        int expectedCount,
        long indexOffset)
    {
        if (indexBytes.Length < 4)
        {
            throw new ObjectStoreException(ObjectStoreErrorKind.ChecksumMismatch, "Asset pack index buffer is truncated.");
        }

        var count = BinaryPrimitives.ReadInt32LittleEndian(indexBytes[..4]);
        var maxPossibleEntries = (indexBytes.Length - 4) / MinSerializedEntryBytes;
        if (count != expectedCount || count < 0 || count > maxPossibleEntries)
        {
            throw new ObjectStoreException(ObjectStoreErrorKind.ChecksumMismatch, "Asset pack index entry count mismatch or out of bounds.");
        }

        var entries = new PackIndexEntry[count];
        var pos = 4;

        for (var i = 0; i < count; i++)
        {
            if (indexBytes.Length - pos < FixedEntryEnvelopeBytes)
            {
                throw new ObjectStoreException(ObjectStoreErrorKind.ChecksumMismatch, "Asset pack index entry truncated.");
            }

            var keyLen = BinaryPrimitives.ReadInt32LittleEndian(indexBytes.Slice(pos, 4));
            if (keyLen <= 0 || indexBytes.Length - pos - FixedEntryEnvelopeBytes < keyLen)
            {
                throw new ObjectStoreException(ObjectStoreErrorKind.ChecksumMismatch, "Asset pack index entry bounds invalid.");
            }

            pos += 4;
            string keyId;
            try
            {
                keyId = StrictUtf8.GetString(indexBytes.Slice(pos, keyLen));
            }
            catch (DecoderFallbackException ex)
            {
                throw new ObjectStoreException(
                    ObjectStoreErrorKind.ChecksumMismatch,
                    "Asset pack index entry contains invalid UTF-8 key bytes.",
                    innerException: ex);
            }

            if (string.IsNullOrWhiteSpace(keyId))
            {
                throw new ObjectStoreException(ObjectStoreErrorKind.ChecksumMismatch, "Asset pack index entry key is empty.");
            }

            pos += keyLen;

            var offset = BinaryPrimitives.ReadInt64LittleEndian(indexBytes.Slice(pos, 8));
            pos += 8;

            var length = BinaryPrimitives.ReadInt32LittleEndian(indexBytes.Slice(pos, 4));
            pos += 4;

            var shaHex = Convert.ToHexStringLower(indexBytes.Slice(pos, AssetPackFormat.Sha256ByteLength));
            pos += AssetPackFormat.Sha256ByteLength;

            var codec = (AssetPackCodec)indexBytes[pos];
            pos += 1;

            if (offset < AssetPackFormat.HeaderSizeBytes ||
                length < 0 ||
                length > indexOffset - AssetPackFormat.HeaderSizeBytes ||
                offset > indexOffset - length ||
                !Enum.IsDefined(codec))
            {
                throw new ObjectStoreException(
                    ObjectStoreErrorKind.ChecksumMismatch,
                    $"Asset pack index entry '{keyId}' payload bounds or codec are invalid.");
            }

            entries[i] = new PackIndexEntry(packId, keyId, offset, length, shaHex, codec);
        }

        if (pos != indexBytes.Length)
        {
            throw new ObjectStoreException(
                ObjectStoreErrorKind.ChecksumMismatch,
                "Asset pack sparse index contains unexpected trailing bytes.");
        }

        return Array.AsReadOnly(entries);
    }

    private static async ValueTask ReadExactlyAsync(Stream stream, byte[] destination, CancellationToken ct)
    {
        var totalRead = 0;
        while (totalRead < destination.Length)
        {
            var read = await stream.ReadAsync(destination.AsMemory(totalRead, destination.Length - totalRead), ct)
                .ConfigureAwait(false);
            if (read == 0)
            {
                throw new ObjectStoreException(
                    ObjectStoreErrorKind.ChecksumMismatch,
                    string.Create(
                        CultureInfo.InvariantCulture,
                        $"Truncated range read: expected {destination.Length} bytes, received {totalRead} bytes."));
            }

            totalRead += read;
        }
    }

    private static void VerifySha256(string expectedHex, string actualHex, string keyId)
    {
        var expectedBytes = Encoding.ASCII.GetBytes(expectedHex.Trim().ToLowerInvariant());
        var actualBytes = Encoding.ASCII.GetBytes(actualHex);
        if (expectedBytes.Length != actualBytes.Length ||
            !CryptographicOperations.FixedTimeEquals(expectedBytes, actualBytes))
        {
            throw new ObjectStoreException(
                ObjectStoreErrorKind.ChecksumMismatch,
                $"Asset pack entry '{keyId}' SHA-256 verification failed (possible data tampering).");
        }
    }
}
