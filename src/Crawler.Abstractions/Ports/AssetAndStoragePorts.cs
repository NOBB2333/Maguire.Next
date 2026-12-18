using Crawler.Abstractions.Execution;
using Crawler.Abstractions.Identifiers;

namespace Crawler.Abstractions.Ports;

/// <summary>
/// Capability flags advertised by an <see cref="IObjectStore"/> provider (TECHNICAL-SPEC.md §12.5.2).
/// </summary>
[Flags]
public enum ObjectStoreCapabilities
{
    /// <summary>No optional capabilities declared.</summary>
    None = 0,

    /// <summary>Supports atomic conditional object creation (if-none-match).</summary>
    ConditionalCreate = 1 << 0,

    /// <summary>Supports server-verified checksums on upload.</summary>
    ChecksumVerification = 1 << 1,

    /// <summary>Supports immutable object versioning.</summary>
    Versioning = 1 << 2,

    /// <summary>Supports byte-range partial reads.</summary>
    RangeRead = 1 << 3,

    /// <summary>Supports streaming multipart upload for large/unknown-length objects.</summary>
    MultipartUpload = 1 << 4,

    /// <summary>Provides strong read-after-write durability guarantees within its configured fault domain.</summary>
    StrongDurability = 1 << 5,
}

/// <summary>
/// Metadata returned by <see cref="IObjectStore.HeadAsync"/> and object commits.
/// </summary>
public sealed record ObjectMetadata(
    string ObjectKey,
    long ContentLength,
    string? ETag,
    string? Sha256Hex,
    string? ContentType,
    DateTimeOffset LastModifiedUtc);

/// <summary>
/// Part ETag record returned for a completed multipart upload segment.
/// </summary>
public sealed record MultipartUploadPart(
    int PartNumber,
    string ETag,
    long ByteLength);

/// <summary>
/// Pluggable object storage contract implemented by Local NVMe and S3 adapters (TECHNICAL-SPEC.md §12.5.2).
/// </summary>
public interface IObjectStore
{
    /// <summary>Gets the unique storage pool/backend identifier.</summary>
    string StoreId { get; }

    /// <summary>Gets the verified capabilities of this storage backend.</summary>
    ObjectStoreCapabilities Capabilities { get; }

    /// <summary>Writes a complete stream to <paramref name="objectKey"/> and returns verified metadata.</summary>
    ValueTask<ObjectMetadata> PutAsync(
        string objectKey,
        Stream content,
        string contentType,
        string? expectedSha256Hex = null,
        CancellationToken ct = default);

    /// <summary>Opens a forward-only stream reading an optional byte range of <paramref name="objectKey"/>.</summary>
    ValueTask<Stream> OpenReadRangeAsync(
        string objectKey,
        long? offset = null,
        long? length = null,
        CancellationToken ct = default);

    /// <summary>Retrieves metadata for <paramref name="objectKey"/>, or <see langword="null"/> if absent.</summary>
    ValueTask<ObjectMetadata?> HeadAsync(string objectKey, CancellationToken ct = default);

    /// <summary>Deletes an unreferenced or orphaned object.</summary>
    ValueTask DeleteAsync(string objectKey, CancellationToken ct = default);

    /// <summary>Initiates a multipart upload and returns the provider upload identifier.</summary>
    ValueTask<string> BeginMultipartAsync(string objectKey, string contentType, CancellationToken ct = default);

    /// <summary>Uploads a single numbered part for an active multipart upload.</summary>
    ValueTask<MultipartUploadPart> UploadPartAsync(
        string objectKey,
        string uploadId,
        int partNumber,
        Stream content,
        CancellationToken ct = default);

    /// <summary>Atomically completes a multipart upload from verified part ETags.</summary>
    ValueTask<ObjectMetadata> CompleteMultipartAsync(
        string objectKey,
        string uploadId,
        IReadOnlyList<MultipartUploadPart> parts,
        CancellationToken ct = default);

    /// <summary>Aborts an incomplete multipart upload and cleans up staging parts.</summary>
    ValueTask AbortMultipartAsync(string objectKey, string uploadId, CancellationToken ct = default);
}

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
