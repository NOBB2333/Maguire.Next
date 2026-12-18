using System.Net;
using Crawler.Abstractions.Execution;
using Crawler.Abstractions.Identifiers;

namespace Crawler.Abstractions.Assets;

/// <summary>
/// Pure-Abstractions URI safety / SSRF validation port invoked prior to network egress by the Asset Engine,
/// Downloader adapter, and Playwright browser adapter (TECHNICAL-SPEC.md §2.2, §9.1, R12).
/// </summary>
public interface IUriSafetyChecker
{
    /// <summary>
    /// Validates <paramref name="uri"/> against configured SSRF and egress policies, throwing a classified
    /// <see cref="Ports.IClassifiedCrawlerException"/> (<see cref="ErrorCategory.SsrfBlocked"/>) on violation.
    /// </summary>
    void ValidateUri(Uri uri);

    /// <summary>
    /// Validates a target DNS hostname and port prior to DNS resolution (prevents cloud metadata &amp; unauthorized ports).
    /// </summary>
    void ValidateHostName(string host, int port);

    /// <summary>
    /// Validates a concrete DNS-resolved <see cref="IPAddress"/> and port BEFORE opening any TCP socket
    /// (eliminates DNS-rebinding TOCTOU attacks).
    /// </summary>
    void ValidateAddress(IPAddress address, int port);
}

/// <summary>
/// Pluggable durable object storage port implemented by Local NVMe and S3-compatible adapters
/// (TECHNICAL-SPEC.md §12.5.2). All operations enforce strict tenant isolation via <see cref="ObjectKey"/>.
/// </summary>
public interface IObjectStore
{
    /// <summary>Gets the explicit unique storage backend / namespace pool identifier (§12.5.2).</summary>
    string StoreId { get; }

    /// <summary>Gets the advertised capability flags for this backend.</summary>
    ObjectStoreCapabilities Capabilities { get; }

    /// <summary>Gets the durability guarantee provided by this backend within its fault domain.</summary>
    StorageDurabilityClass DurabilityClass { get; }

    /// <summary>
    /// Streams <paramref name="content"/> atomically to <paramref name="key"/> while computing SHA-256 and enforcing
    /// optional size, checksum, and conditional-create guarantees.
    /// </summary>
    ValueTask<ObjectWriteReceipt> PutAsync(
        ObjectKey key,
        Stream content,
        ObjectWriteOptions? options = null,
        CancellationToken ct = default);

    /// <summary>
    /// Opens a forward-only stream reading strictly the byte range <c>[offset, offset + length)</c> (or to EOF when
    /// <paramref name="length"/> is <see langword="null"/>) without scanning the full object.
    /// </summary>
    ValueTask<Stream> GetRangeAsync(
        ObjectKey key,
        long offset = 0,
        long? length = null,
        CancellationToken ct = default);

    /// <summary>Retrieves object metadata for <paramref name="key"/>, or <see langword="null"/> if absent.</summary>
    ValueTask<ObjectMetadata?> HeadAsync(ObjectKey key, CancellationToken ct = default);

    /// <summary>Idempotently deletes the object at <paramref name="key"/>; returns <see langword="true"/> if removed.</summary>
    ValueTask<bool> DeleteAsync(ObjectKey key, CancellationToken ct = default);

    /// <summary>Initiates a multipart upload session for <paramref name="key"/>.</summary>
    ValueTask<MultipartUploadSession> BeginMultipartAsync(
        ObjectKey key,
        string? contentType = null,
        CancellationToken ct = default);

    /// <summary>Uploads a single 1-based numbered part into an active <paramref name="session"/>.</summary>
    ValueTask<UploadedPartInfo> UploadPartAsync(
        MultipartUploadSession session,
        int partNumber,
        Stream content,
        long? expectedLength = null,
        CancellationToken ct = default);

    /// <summary>Atomically completes <paramref name="session"/> from verified ordered parts and returns its write receipt.</summary>
    ValueTask<ObjectWriteReceipt> CompleteMultipartAsync(
        MultipartUploadSession session,
        IReadOnlyList<UploadedPartInfo> parts,
        CancellationToken ct = default);

    /// <summary>Idempotently aborts an incomplete multipart upload session and cleans up staged parts.</summary>
    ValueTask AbortMultipartAsync(MultipartUploadSession session, CancellationToken ct = default);

    /// <summary>Enumerates stale staged objects or incomplete multipart sessions last modified strictly before <paramref name="olderThanUtc"/>.</summary>
    ValueTask<IReadOnlyList<StagedObjectInfo>> ListStagingOrphansAsync(
        DateTimeOffset olderThanUtc,
        int limit = 100,
        CancellationToken ct = default);
}

/// <summary>
/// Optional prefix-enumeration capability implemented by <see cref="IObjectStore"/> backends (Local NVMe, S3)
/// enabling immutable per-segment manifest discovery without shared mutable catalog files (TECHNICAL-SPEC.md §7.3, WP06-02).
/// </summary>
public interface IObjectStorePrefixLister
{
    /// <summary>
    /// Lists committed <see cref="ObjectKey"/> entries strictly inside <paramref name="tenantId"/> and
    /// <paramref name="namespace"/> whose relative <see cref="ObjectKey.Key"/> starts with <paramref name="keyPrefix"/>.
    /// </summary>
    ValueTask<IReadOnlyList<ObjectKey>> ListByPrefixAsync(
        TenantId tenantId,
        string @namespace,
        string keyPrefix,
        int limit = 10_000,
        CancellationToken ct = default);
}

/// <summary>
/// Durable catalog port managing download resume checkpoints, tenant-scoped CAS objects, business references,
/// HTTP conditional URL validators, and refcount-safe orphan mark-sweep (TECHNICAL-SPEC.md §11.2, §12.5.2, R09).
/// </summary>
public interface IAssetCatalogStore
{
    /// <summary>Retrieves an active download resume checkpoint scoped by <c>(TenantId, AssetId)</c>, or <see langword="null"/> if absent.</summary>
    ValueTask<AssetCheckpointRecord?> GetCheckpointAsync(TenantId tenantId, AssetId assetId, CancellationToken ct = default);

    /// <summary>
    /// Persists a flushed download checkpoint enforcing monotonic <see cref="AssetCheckpointRecord.Version"/> CAS fencing
    /// within <c>(TenantId, AssetId)</c>. Returns <see langword="true"/> if saved, or <see langword="false"/> if a newer/equal version already exists.
    /// </summary>
    ValueTask<bool> SaveCheckpointAsync(AssetCheckpointRecord checkpoint, CancellationToken ct = default);

    /// <summary>Idempotently removes a checkpoint scoped by <c>(TenantId, AssetId)</c> after atomic publication or terminal reset.</summary>
    ValueTask DeleteCheckpointAsync(TenantId tenantId, AssetId assetId, CancellationToken ct = default);

    /// <summary>
    /// Atomically publishes an <see cref="AssetObjectRecord"/> (strictly deduplicating within <c>(TenantId, ContentSha256)</c> —
    /// NEVER across tenants!) together with its <see cref="AssetReferenceRecord"/> inside a single ACID transaction.
    /// </summary>
    ValueTask<AssetPublishResult> PublishObjectAndReferenceAsync(
        AssetObjectRecord candidateObject,
        AssetReferenceRecord reference,
        CancellationToken ct = default);

    /// <summary>
    /// Atomically attaches <paramref name="reference"/> to an ALREADY EXISTING committed object (<paramref name="objectId"/>,
    /// <paramref name="tenantId"/>) serialized against concurrent GC deletion. NEVER inserts or resurrects a deleted object;
    /// returns <see langword="null"/> if the object no longer exists.
    /// </summary>
    ValueTask<AssetObjectRecord?> TryAddReferenceToExistingObjectAsync(
        string objectId,
        TenantId tenantId,
        AssetReferenceRecord reference,
        CancellationToken ct = default);

    /// <summary>Retrieves a committed CAS object by tenant scope and content SHA-256 hex digest, or <see langword="null"/>.</summary>
    ValueTask<AssetObjectRecord?> FindObjectByHashAsync(
        TenantId tenantId,
        string contentSha256,
        CancellationToken ct = default);

    /// <summary>Retrieves a committed CAS object by identifier, or <see langword="null"/>.</summary>
    ValueTask<AssetObjectRecord?> GetObjectAsync(string objectId, CancellationToken ct = default);

    /// <summary>Returns <see langword="true"/> when <paramref name="objectKey"/> in <paramref name="storeId"/> is a committed catalog object.</summary>
    ValueTask<bool> IsObjectKeyCommittedAsync(string storeId, string objectKey, CancellationToken ct = default);

    /// <summary>Lists all committed references pointing to <paramref name="objectId"/>.</summary>
    ValueTask<IReadOnlyList<AssetReferenceRecord>> ListReferencesByObjectAsync(
        string objectId,
        CancellationToken ct = default);

    /// <summary>Lists references created for a tenant and optional Run/Task filter.</summary>
    ValueTask<IReadOnlyList<AssetReferenceRecord>> ListReferencesByRunAsync(
        TenantId tenantId,
        RunId runId,
        GlobalTaskId? taskId = null,
        CancellationToken ct = default);

    /// <summary>Deletes a specific business reference by <paramref name="referenceId"/>; returns <see langword="true"/> if deleted.</summary>
    ValueTask<bool> DeleteReferenceAsync(string referenceId, CancellationToken ct = default);

    /// <summary>Looks up a cached HTTP conditional validator strictly scoped by <c>(TenantId, SourceId, AuthScope, CanonicalUrl)</c>.</summary>
    ValueTask<AssetUrlValidatorRecord?> GetUrlValidatorAsync(
        TenantId tenantId,
        string sourceId,
        string authScope,
        string canonicalUrl,
        CancellationToken ct = default);

    /// <summary>Atomically inserts or updates an HTTP conditional URL validator entry.</summary>
    ValueTask UpsertUrlValidatorAsync(AssetUrlValidatorRecord validator, CancellationToken ct = default);

    /// <summary>
    /// Lists committed CAS objects whose retention has expired (or is null) and that currently have zero rows
    /// in <c>assets.reference</c>, up to <paramref name="limit"/>.
    /// </summary>
    ValueTask<IReadOnlyList<AssetObjectRecord>> ListExpiredUnreferencedObjectsAsync(
        DateTimeOffset nowUtc,
        int limit = 100,
        CancellationToken ct = default);

    /// <summary>
    /// Returns <see langword="true"/> when <paramref name="stagingKey"/> or <paramref name="multipartUploadId"/> is
    /// referenced by an active download/upload checkpoint so orphan GC never deletes in-progress uploads.
    /// </summary>
    ValueTask<bool> IsStagingKeyOrUploadActiveInCheckpointAsync(
        string? stagingKey,
        string? multipartUploadId,
        CancellationToken ct = default);

    /// <summary>
    /// Atomically verifies zero references remain for <paramref name="objectId"/>, enqueues its physical key into the
    /// durable pending-delete ledger (<c>assets.pending_delete</c>), and deletes the catalog object row.
    /// Returns <see langword="false"/> if ANY <c>assets.reference</c> row still points to <paramref name="objectId"/>.
    /// </summary>
    ValueTask<bool> TryDeleteUnreferencedObjectAsync(string objectId, CancellationToken ct = default);

    /// <summary>
    /// Lists durable pending-delete tombstones for <paramref name="storeId"/> awaiting physical object-store deletion.
    /// </summary>
    ValueTask<IReadOnlyList<PendingObjectDeleteRecord>> ListPendingDeletesAsync(
        string storeId,
        int limit = 100,
        CancellationToken ct = default);

    /// <summary>
    /// Removes a durable pending-delete tombstone after the physical object has been deleted from <see cref="IObjectStore"/>.
    /// </summary>
    ValueTask CompletePendingDeleteAsync(
        string storeId,
        string objectKey,
        CancellationToken ct = default);
}

/// <summary>
/// Optional adapter boundary allowing third-party multipart downloaders (such as <c>bezzad/Downloader</c>)
/// to plug into <c>Crawler.Assets</c> strictly under <see cref="Resources.IResourceGovernor"/> and <see cref="IUriSafetyChecker"/>
/// (TECHNICAL-SPEC.md §2.2, §9.2).
/// </summary>
public interface IAssetDownloadTransport
{
    /// <summary>Gets the stable adapter identifier (e.g., <c>"downloader"</c>).</summary>
    string AdapterId { get; }

    /// <summary>
    /// Downloads <paramref name="request"/> into <paramref name="destinationFilePath"/> under governed concurrency/memory budgets
    /// and returns verified size and SHA-256 metadata.
    /// </summary>
    ValueTask<AssetDownloadTransportResult> DownloadToFileAsync(
        AssetDownloadTransportRequest request,
        string destinationFilePath,
        CancellationToken ct = default);
}

/// <summary>
/// Isolated headless browser transport boundary outputting unified single-owner <see cref="CrawlResponse"/> instances
/// under bounded <see cref="Resources.ResourceKind.BrowserSlot"/> admission and per-request SSRF routing (§9.2).
/// </summary>
public interface IBrowserTransport : IAsyncDisposable
{
    /// <summary>Gets the stable browser transport identifier (e.g., <c>"playwright"</c>).</summary>
    string TransportId { get; }

    /// <summary>
    /// Navigates to <see cref="BrowserFetchRequest.Uri"/> inside an isolated browser context with per-subresource SSRF
    /// interception and returns a unified single-owner <see cref="CrawlResponse"/>.
    /// </summary>
    ValueTask<CrawlResponse> FetchAsync(BrowserFetchRequest request, CancellationToken ct = default);
}
