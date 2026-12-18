using Crawler.Abstractions.Execution;
using Crawler.Abstractions.Identifiers;

namespace Crawler.Abstractions.Ports;

/// <summary>
/// Versioned immutable L3 cold segment manifest (TECHNICAL-SPEC.md §7.1, §7.3, §12.5.2).
/// </summary>
public sealed record SegmentManifest(
    string SegmentId,
    PartitionId PartitionId,
    int FormatVersion,
    long RecordCount,
    long TotalBytes,
    string Sha256Hex,
    long Generation,
    DateTimeOffset SealedAtUtc);

/// <summary>
/// Append-only sealed segment store for L3 cold task blocks and archives (TECHNICAL-SPEC.md §7.3, §12.5.2).
/// </summary>
public interface ISegmentStore
{
    /// <summary>Appends a serialized record payload into an unsealed staging segment and returns its byte offset.</summary>
    ValueTask<long> AppendAsync(
        PartitionId partitionId,
        string segmentId,
        ReadOnlyMemory<byte> recordBytes,
        CancellationToken ct = default);

    /// <summary>Flushes, checksums, and seals a staging segment into an immutable segment manifest.</summary>
    ValueTask<SegmentManifest> SealAsync(
        PartitionId partitionId,
        string segmentId,
        CancellationToken ct = default);

    /// <summary>Reads a verified byte range from a sealed segment.</summary>
    ValueTask<ReadOnlyMemory<byte>> ReadRangeAsync(
        SegmentManifest manifest,
        long offset,
        int length,
        CancellationToken ct = default);

    /// <summary>Atomically publishes a sealed segment manifest generation.</summary>
    ValueTask PublishManifestAsync(SegmentManifest manifest, CancellationToken ct = default);

    /// <summary>Recovers all committed manifests for a partition after restart.</summary>
    ValueTask<IReadOnlyList<SegmentManifest>> RecoverManifestsAsync(
        PartitionId partitionId,
        CancellationToken ct = default);
}

/// <summary>
/// Asset Engine contract coordinating streaming downloads, Range resume, CAS deduplication, and atomic object publication
/// (TECHNICAL-SPEC.md §9.2, §11.2).
/// </summary>
public interface IAssetEngine
{
    /// <summary>Downloads a remote asset via streaming/Range with integrity verification and returns a committed <see cref="AssetReference"/>.</summary>
    ValueTask<AssetReference> AcquireRemoteAssetAsync(
        TenantId tenantId,
        AssetRequest request,
        CancellationToken ct = default);

    /// <summary>Stores already-acquired binary content with CAS deduplication and returns a committed <see cref="AssetReference"/>.</summary>
    ValueTask<AssetReference> StoreContentAssetAsync(
        TenantId tenantId,
        AssetContent content,
        CancellationToken ct = default);

    /// <summary>Looks up an existing committed asset by tenant scope and SHA-256 hex digest.</summary>
    ValueTask<AssetReference?> TryFindByHashAsync(
        TenantId tenantId,
        string sha256Hex,
        CancellationToken ct = default);
}
