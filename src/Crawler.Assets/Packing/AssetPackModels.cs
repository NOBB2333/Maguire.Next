using Crawler.Abstractions.Assets;

namespace Crawler.Assets.Packing;

/// <summary>
/// Compression codec identifier stored per entry inside an immutable asset pack container (§12.5.1).
/// </summary>
public enum AssetPackCodec : byte
{
    /// <summary>Uncompressed raw identity payload allowing zero-decompression Range GET reads.</summary>
    Raw = 0,
}

/// <summary>
/// Immutable sparse index entry locating a single small object inside a sealed pack container:
/// <c>(pack_id, offset, length, sha256, codec, key_id)</c> (TECHNICAL-SPEC.md §12.5.1).
/// </summary>
public sealed record PackIndexEntry(
    string PackId,
    string KeyId,
    long Offset,
    int Length,
    string Sha256Hex,
    AssetPackCodec Codec = AssetPackCodec.Raw);

/// <summary>
/// Sealed immutable pack manifest returned by <see cref="AssetPackWriter"/> after publishing to <see cref="IObjectStore"/>.
/// </summary>
public sealed record SealedAssetPackManifest(
    string PackId,
    ObjectKey PackObjectKey,
    uint FormatVersion,
    long TotalBytes,
    long IndexOffset,
    int IndexLength,
    string FooterSha256Hex,
    IReadOnlyList<PackIndexEntry> Entries);

/// <summary>
/// Configuration options for <see cref="AssetPackWriter"/> (64–256 MiB production pack targets per §12.5.1).
/// </summary>
public sealed class AssetPackOptions
{
    /// <summary>Default production target pack size (64 MiB per §12.5.1).</summary>
    public const long DefaultTargetPackBytes = 64L * 1024 * 1024;

    /// <summary>Maximum recommended production target pack size (256 MiB per §12.5.1).</summary>
    public const long MaxRecommendedPackBytes = 256L * 1024 * 1024;

    /// <summary>Gets or sets the target hard cap in bytes for a single sealed pack (default 64 MiB).</summary>
    public long TargetPackBytes { get; init; } = DefaultTargetPackBytes;

    /// <summary>Validates configured pack options.</summary>
    public void Validate()
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(TargetPackBytes);
    }
}

/// <summary>
/// Binary layout constants shared between <see cref="AssetPackWriter"/> and <see cref="AssetPackReader"/>.
/// </summary>
internal static class AssetPackFormat
{
    public const uint CurrentVersion = 1;
    public const int HeaderSizeBytes = 16;
    public const int FooterSizeBytes = 64;
    public const int Sha256ByteLength = 32;

    public static ReadOnlySpan<byte> HeaderMagic => "CRWLPAK1"u8;
    public static ReadOnlySpan<byte> FooterMagic => "1KAPWLRC"u8;
}
