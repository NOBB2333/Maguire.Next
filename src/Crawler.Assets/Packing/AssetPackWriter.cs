using System.Buffers;
using System.Buffers.Binary;
using System.Globalization;
using System.Security.Cryptography;
using System.Text;
using Crawler.Abstractions.Assets;

namespace Crawler.Assets.Packing;

/// <summary>
/// Builds an immutable sealed binary pack container bundling small objects with a magic header, sparse index,
/// and 64-byte SHA-256 footer digest for O(1) byte-range random lookups without reading or decompressing the full pack
/// (TECHNICAL-SPEC.md §12.5.1).
/// </summary>
public sealed class AssetPackWriter : IDisposable
{
    private readonly string _packId;
    private readonly AssetPackOptions _options;
    private readonly string _tempFilePath;
    private readonly FileStream _stream;
    private readonly IncrementalHash _packHasher;
    private readonly List<PackIndexEntry> _entries = [];
    private readonly HashSet<string> _keyIds = new(StringComparer.Ordinal);
    private long _indexBytes = 4; // 4-byte entry count header
    private bool _sealed;
    private int _disposed;

    /// <summary>Initializes a new <see cref="AssetPackWriter"/> for <paramref name="packId"/>.</summary>
    public AssetPackWriter(string packId, AssetPackOptions? options = null, string? stagingDirectory = null)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(packId);
        _packId = packId.Trim();
        _options = options ?? new AssetPackOptions();
        _options.Validate();

        var dir = string.IsNullOrWhiteSpace(stagingDirectory)
            ? Path.Combine(Path.GetTempPath(), "crawler-v7-pack-staging")
            : Path.GetFullPath(stagingDirectory);
        Directory.CreateDirectory(dir);

        _tempFilePath = Path.Combine(dir, $"pack-{Guid.NewGuid():N}.tmp");
        _stream = new FileStream(
            _tempFilePath,
            FileMode.CreateNew,
            FileAccess.ReadWrite,
            FileShare.None,
            64 * 1024,
            FileOptions.Asynchronous | FileOptions.SequentialScan);
        _packHasher = IncrementalHash.CreateHash(HashAlgorithmName.SHA256);

        WriteHeader();
    }

    /// <summary>Gets the pack identifier.</summary>
    public string PackId => _packId;

    /// <summary>Gets the number of entries currently appended.</summary>
    public int EntryCount => _entries.Count;

    /// <summary>Gets the current written payload + header byte offset.</summary>
    public long CurrentPayloadBytes => _stream.Length;

    /// <summary>
    /// Appends a single small object payload into the pack container and returns its <see cref="PackIndexEntry"/>.
    /// Throws <see cref="InvalidOperationException"/> if appending would exceed <see cref="AssetPackOptions.TargetPackBytes"/>
    /// or if <paramref name="keyId"/> is duplicated within the same pack.
    /// </summary>
    public PackIndexEntry AddEntry(string keyId, ReadOnlySpan<byte> payload, AssetPackCodec codec = AssetPackCodec.Raw)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        if (_sealed)
        {
            throw new InvalidOperationException("Cannot append entries after the asset pack has been sealed.");
        }

        ArgumentException.ThrowIfNullOrWhiteSpace(keyId);
        if (codec != AssetPackCodec.Raw)
        {
            throw new NotSupportedException($"Unsupported AssetPackCodec '{codec}'.");
        }

        var trimmedKeyId = keyId.Trim();
        if (!_keyIds.Add(trimmedKeyId))
        {
            throw new InvalidOperationException($"Duplicate key_id '{trimmedKeyId}' in pack '{_packId}'.");
        }

        // Exact sparse index size: 4 (count) + sum(4 + utf8KeyLen + 8 + 4 + 32 + 1) = 4 + sum(49 + utf8KeyLen) (WP05-09).
        var keyUtf8ByteCount = Encoding.UTF8.GetByteCount(trimmedKeyId);
        var entryIndexBytes = 4L + keyUtf8ByteCount + 8L + 4L + AssetPackFormat.Sha256ByteLength + 1L;
        var projectedTotalBytes = _stream.Length + payload.Length + _indexBytes + entryIndexBytes + AssetPackFormat.FooterSizeBytes;
        if (projectedTotalBytes > _options.TargetPackBytes)
        {
            _keyIds.Remove(trimmedKeyId);
            throw new InvalidOperationException(
                string.Create(
                    CultureInfo.InvariantCulture,
                    $"Appending entry '{trimmedKeyId}' ({payload.Length} bytes) would exceed TargetPackBytes ({_options.TargetPackBytes} bytes)."));
        }

        var offset = _stream.Position;
        var entryShaHex = Convert.ToHexStringLower(SHA256.HashData(payload));

        _stream.Write(payload);
        _packHasher.AppendData(payload);

        var entry = new PackIndexEntry(_packId, trimmedKeyId, offset, payload.Length, entryShaHex, codec);
        _entries.Add(entry);
        _indexBytes += entryIndexBytes;
        return entry;
    }

    /// <summary>
    /// Writes the sparse index and SHA-256 footer digest, flushes, publishes the sealed pack to <paramref name="store"/>,
    /// and returns its immutable <see cref="SealedAssetPackManifest"/>.
    /// </summary>
    public async ValueTask<SealedAssetPackManifest> SealAndPublishAsync(
        IObjectStore store,
        ObjectKey packKey,
        CancellationToken ct = default)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        ArgumentNullException.ThrowIfNull(store);
        ArgumentNullException.ThrowIfNull(packKey);
        if (_sealed)
        {
            throw new InvalidOperationException("AssetPackWriter has already been sealed.");
        }

        if (_entries.Count == 0)
        {
            throw new InvalidOperationException("Cannot seal an empty asset pack with zero entries.");
        }

        _sealed = true;

        var indexOffset = _stream.Position;
        var indexBytes = SerializeSparseIndex(_entries);
        await _stream.WriteAsync(indexBytes, ct).ConfigureAwait(false);
        _packHasher.AppendData(indexBytes);

        var footerDigest = _packHasher.GetHashAndReset();
        var footerDigestHex = Convert.ToHexStringLower(footerDigest);

        var footer = new byte[AssetPackFormat.FooterSizeBytes];
        BinaryPrimitives.WriteInt64LittleEndian(footer.AsSpan(0, 8), indexOffset);
        BinaryPrimitives.WriteInt32LittleEndian(footer.AsSpan(8, 4), indexBytes.Length);
        BinaryPrimitives.WriteInt32LittleEndian(footer.AsSpan(12, 4), _entries.Count);
        footerDigest.CopyTo(footer.AsSpan(16, AssetPackFormat.Sha256ByteLength));
        BinaryPrimitives.WriteUInt32LittleEndian(footer.AsSpan(48, 4), AssetPackFormat.CurrentVersion);
        BinaryPrimitives.WriteUInt32LittleEndian(footer.AsSpan(52, 4), 0u);
        AssetPackFormat.FooterMagic.CopyTo(footer.AsSpan(56, 8));

        await _stream.WriteAsync(footer, ct).ConfigureAwait(false);
        await _stream.FlushAsync(ct).ConfigureAwait(false);

        var totalBytes = _stream.Length;
        _stream.Position = 0;

        await store.PutAsync(
            packKey,
            _stream,
            new ObjectWriteOptions(
                conditionalCreate: false,
                contentType: "application/x-crawler-asset-pack",
                expectedSha256: null,
                maxBytes: _options.TargetPackBytes),
            ct).ConfigureAwait(false);

        return new SealedAssetPackManifest(
            _packId,
            packKey,
            AssetPackFormat.CurrentVersion,
            totalBytes,
            indexOffset,
            indexBytes.Length,
            footerDigestHex,
            Array.AsReadOnly(_entries.ToArray()));
    }

    /// <inheritdoc />
    public void Dispose()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
        {
            return;
        }

        try
        {
            _packHasher.Dispose();
        }
        finally
        {
            try
            {
                _stream.Dispose();
            }
            finally
            {
                try
                {
                    if (File.Exists(_tempFilePath))
                    {
                        File.Delete(_tempFilePath);
                    }
                }
                catch (IOException)
                {
                    // Best-effort temp cleanup.
                }
            }
        }
    }

    private void WriteHeader()
    {
        Span<byte> header = stackalloc byte[AssetPackFormat.HeaderSizeBytes];
        AssetPackFormat.HeaderMagic.CopyTo(header[..8]);
        BinaryPrimitives.WriteUInt32LittleEndian(header[8..12], AssetPackFormat.CurrentVersion);
        BinaryPrimitives.WriteUInt32LittleEndian(header[12..16], 0u);
        _stream.Write(header);
        _packHasher.AppendData(header);
    }

    private static byte[] SerializeSparseIndex(List<PackIndexEntry> entries)
    {
        using var ms = new MemoryStream(entries.Count * 64);
        Span<byte> intBuf = stackalloc byte[8];

        BinaryPrimitives.WriteInt32LittleEndian(intBuf[..4], entries.Count);
        ms.Write(intBuf[..4]);

        for (var i = 0; i < entries.Count; i++)
        {
            var e = entries[i];
            var keyBytes = Encoding.UTF8.GetBytes(e.KeyId);
            BinaryPrimitives.WriteInt32LittleEndian(intBuf[..4], keyBytes.Length);
            ms.Write(intBuf[..4]);
            ms.Write(keyBytes);

            BinaryPrimitives.WriteInt64LittleEndian(intBuf, e.Offset);
            ms.Write(intBuf);

            BinaryPrimitives.WriteInt32LittleEndian(intBuf[..4], e.Length);
            ms.Write(intBuf[..4]);

            var shaBytes = Convert.FromHexString(e.Sha256Hex);
            ms.Write(shaBytes);

            ms.WriteByte((byte)e.Codec);
        }

        return ms.ToArray();
    }
}
