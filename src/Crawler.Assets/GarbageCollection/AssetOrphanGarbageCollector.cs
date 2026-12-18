using Crawler.Abstractions.Assets;

namespace Crawler.Assets.GarbageCollection;

/// <summary>
/// Summary returned by a single <see cref="AssetOrphanGarbageCollector.SweepAsync"/> mark-sweep cycle.
/// </summary>
public sealed record OrphanSweepReport(
    int StagingOrphansDeleted,
    int MultipartUploadsAborted,
    int CommittedStagingObjectsSpared,
    int ExpiredUnreferencedObjectsDeleted,
    int ReferencedOrActiveObjectsSkipped);

/// <summary>
/// Safe mark-sweep orphan garbage collector cleaning expired uncommitted staging uploads/multiparts
/// (respecting a configurable grace period so active uploads are NEVER deleted) and expired zero-refcount
/// CAS objects after atomically re-verifying refcount == 0 in <see cref="IAssetCatalogStore"/>
/// (TECHNICAL-SPEC.md §11.2, §12.5.2).
/// </summary>
public sealed class AssetOrphanGarbageCollector
{
    private readonly IObjectStore _objectStore;
    private readonly IAssetCatalogStore _catalogStore;
    private readonly TimeSpan _stagingGracePeriod;
    private readonly TimeProvider _timeProvider;

    /// <summary>Initializes an <see cref="AssetOrphanGarbageCollector"/>.</summary>
    public AssetOrphanGarbageCollector(
        IObjectStore objectStore,
        IAssetCatalogStore catalogStore,
        TimeSpan? stagingGracePeriod = null,
        TimeProvider? timeProvider = null)
    {
        ArgumentNullException.ThrowIfNull(objectStore);
        ArgumentNullException.ThrowIfNull(catalogStore);
        var grace = stagingGracePeriod ?? TimeSpan.FromMinutes(30);
        if (grace < TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(stagingGracePeriod), "StagingGracePeriod cannot be negative.");
        }

        _objectStore = objectStore;
        _catalogStore = catalogStore;
        _stagingGracePeriod = grace;
        _timeProvider = timeProvider ?? TimeProvider.System;
    }

    /// <summary>
    /// Executes one bounded mark-sweep cycle across staging orphans and expired unreferenced CAS objects.
    /// </summary>
    public async ValueTask<OrphanSweepReport> SweepAsync(int batchLimit = 100, CancellationToken ct = default)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(batchLimit);
        ct.ThrowIfCancellationRequested();

        var nowUtc = _timeProvider.GetUtcNow();
        var stagingCutoffUtc = nowUtc - _stagingGracePeriod;

        var stagingDeleted = 0;
        var multipartAborted = 0;
        var committedStagingSpared = 0;
        var expiredObjectsDeleted = 0;
        var skippedReferenced = 0;

        // 1. Sweep staging orphans older than (now - stagingGracePeriod) that are NOT active in checkpoints or committed in catalog.
        var stagedOrphans = await _objectStore.ListStagingOrphansAsync(stagingCutoffUtc, batchLimit, ct)
            .ConfigureAwait(false);

        for (var i = 0; i < stagedOrphans.Count; i++)
        {
            ct.ThrowIfCancellationRequested();
            var candidate = stagedOrphans[i];

            // WP05-05: Never abort or delete a staging key or multipart upload referenced by an active download checkpoint!
            var isActiveCheckpoint = await _catalogStore.IsStagingKeyOrUploadActiveInCheckpointAsync(
                stagingKey: candidate.UploadId is null ? candidate.Key.FullObjectPath : null,
                multipartUploadId: candidate.UploadId,
                ct).ConfigureAwait(false);
            if (isActiveCheckpoint)
            {
                skippedReferenced++;
                continue;
            }

            if (!string.IsNullOrEmpty(candidate.UploadId))
            {
                await _objectStore.AbortMultipartAsync(
                    new MultipartUploadSession(
                        candidate.StoreId,
                        candidate.Key,
                        candidate.UploadId,
                        ContentType: null,
                        candidate.LastModifiedUtc),
                    ct).ConfigureAwait(false);
                multipartAborted++;
                continue;
            }

            // Never delete a staging key that was already committed into assets.object!
            var isCommitted = await _catalogStore.IsObjectKeyCommittedAsync(
                candidate.StoreId,
                candidate.Key.FullObjectPath,
                ct).ConfigureAwait(false);
            if (isCommitted)
            {
                committedStagingSpared++;
                continue;
            }

            if (await _objectStore.DeleteAsync(candidate.Key, ct).ConfigureAwait(false))
            {
                stagingDeleted++;
            }
        }

        // 2. Atomically tombstone & delete expired CAS objects whose refcount == 0 inside catalog (inserts assets.pending_delete).
        var unreferencedCandidates = await _catalogStore.ListExpiredUnreferencedObjectsAsync(nowUtc, batchLimit, ct)
            .ConfigureAwait(false);

        for (var i = 0; i < unreferencedCandidates.Count; i++)
        {
            ct.ThrowIfCancellationRequested();
            var obj = unreferencedCandidates[i];

            if (!string.Equals(obj.StoreId, _objectStore.StoreId, StringComparison.Ordinal))
            {
                continue;
            }

            // Atomically verify refcount == 0, insert durable pending_delete tombstone, and delete assets.object row!
            // If a concurrent PublishObjectAndReferenceAsync or TryAddReferenceToExistingObjectAsync added a reference,
            // TryDeleteUnreferencedObjectAsync returns false and we MUST NOT touch the physical object!
            var catalogDeleted = await _catalogStore.TryDeleteUnreferencedObjectAsync(obj.ObjectId, ct)
                .ConfigureAwait(false);
            if (!catalogDeleted)
            {
                skippedReferenced++;
            }
        }

        // 3. Crash-safe physical sweep of durable pending_delete tombstones (idempotent & recoverable across worker crashes).
        var pendingDeletes = await _catalogStore.ListPendingDeletesAsync(_objectStore.StoreId, batchLimit, ct)
            .ConfigureAwait(false);

        for (var i = 0; i < pendingDeletes.Count; i++)
        {
            ct.ThrowIfCancellationRequested();
            var pending = pendingDeletes[i];

            if (ObjectKey.TryParseFullPath(pending.ObjectKey, out var parsedKey) && parsedKey is not null)
            {
                await _objectStore.DeleteAsync(parsedKey, ct).ConfigureAwait(false);
            }

            await _catalogStore.CompletePendingDeleteAsync(pending.StoreId, pending.ObjectKey, ct)
                .ConfigureAwait(false);
            expiredObjectsDeleted++;
        }

        return new OrphanSweepReport(
            stagingDeleted,
            multipartAborted,
            committedStagingSpared,
            expiredObjectsDeleted,
            skippedReferenced);
    }
}
