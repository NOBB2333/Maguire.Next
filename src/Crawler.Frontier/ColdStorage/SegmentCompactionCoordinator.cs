using System.Globalization;
using Crawler.Abstractions.Frontier;
using Crawler.Abstractions.Ports;

namespace Crawler.Frontier.ColdStorage;

/// <summary>
/// Reference-counted active reader epoch lease preventing physical deletion of an immutable cold segment generation
/// while any reader is still consuming it during compaction or migration (TECHNICAL-SPEC.md §7.3, R16).
/// </summary>
public sealed class SegmentReadEpochLease : IDisposable
{
    private readonly Action<string, long> _releaseCallback;
    private int _disposed;

    internal SegmentReadEpochLease(string segmentId, long generation, Action<string, long> releaseCallback)
    {
        SegmentId = segmentId;
        Generation = generation;
        _releaseCallback = releaseCallback;
    }

    /// <summary>Gets the logical segment identifier guarded by this read lease.</summary>
    public string SegmentId { get; }

    /// <summary>Gets the immutable segment manifest generation guarded by this read lease.</summary>
    public long Generation { get; }

    /// <summary>Idempotently releases this read lease, decrementing the active reader count for <c>(SegmentId, Generation)</c>.</summary>
    public void Dispose()
    {
        if (Interlocked.Exchange(ref _disposed, 1) == 0)
        {
            _releaseCallback(SegmentId, Generation);
        }
    }
}

/// <summary>
/// Result of executing a crash-safe compaction or migration via <see cref="SegmentCompactionCoordinator"/>.
/// </summary>
public sealed record SegmentCompactionResult(
    bool SwitchedManifest,
    ColdSegmentManifestRecord ActiveManifest,
    SegmentManifest? NewPhysicalManifest,
    long LiveRecordsWritten,
    long SkippedTombstoneRecords,
    bool OldSegmentQueuedForDelayedGc);

/// <summary>
/// Crash-safe compaction and migration coordinator enforcing exact §7.3, §7.4 &amp; R16 ordering:
/// verify source manifest against authoritative state -> write compacted/migrated segment to target store ->
/// seal &amp; verify footer SHA-256 + record count BEFORE publishing manifest ->
/// atomically CAS-switch <see cref="ITaskBlockStore.TrySwitchSegmentManifestAsync"/> ->
/// persist durable <see cref="ColdSegmentStatus.PendingDelete"/> tombstone ->
/// atomically retire and delete old physical segment ONLY AFTER active <see cref="SegmentReadEpochLease"/> count hits 0
/// AND grace period elapses.
/// </summary>
public sealed class SegmentCompactionCoordinator
{
    private readonly ITaskBlockStore _blockStore;
    private readonly TimeProvider _timeProvider;
    private readonly Lock _sync = new();
    private readonly Dictionary<(string SegmentId, long Generation), int> _activeReaders = [];
    private readonly HashSet<(string SegmentId, long Generation)> _retiringSegments = [];
    private readonly List<PendingOldSegmentReclamation> _pendingReclamations = [];

    /// <summary>Initializes a new <see cref="SegmentCompactionCoordinator"/>.</summary>
    public SegmentCompactionCoordinator(ITaskBlockStore blockStore, TimeProvider? timeProvider = null)
    {
        ArgumentNullException.ThrowIfNull(blockStore);
        _blockStore = blockStore;
        _timeProvider = timeProvider ?? TimeProvider.System;
    }

    /// <summary>
    /// Computes the deterministic durable tombstone manifest identifier persisted in <see cref="ITaskBlockStore"/>
    /// with status <see cref="ColdSegmentStatus.PendingDelete"/> for a superseded segment generation.
    /// </summary>
    public static string GetPendingDeleteManifestId(string logicalSegmentId, long oldGeneration)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(logicalSegmentId);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(oldGeneration);
        return string.Create(CultureInfo.InvariantCulture, $"{logicalSegmentId}@gen{oldGeneration}");
    }

    /// <summary>
    /// Acquires a reference-counted read lease for <c>(segmentId, generation)</c>.
    /// Rejects any generation already marked retiring for reclamation to eliminate delete-while-reading TOCTOU races (R16).
    /// While at least one lease is active, <see cref="TryReclaimEligibleOldSegmentsAsync"/> will NEVER retire or delete the
    /// physical segment backing that generation.
    /// </summary>
    public SegmentReadEpochLease AcquireReadLease(string segmentId, long generation)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(segmentId);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(generation);

        var key = (segmentId, generation);
        using (_sync.EnterScope())
        {
            if (_retiringSegments.Contains(key))
            {
                throw new InvalidOperationException(
                    $"Segment '{segmentId}' generation {generation} is currently retiring for reclamation and cannot accept new read leases.");
            }

            _activeReaders[key] = _activeReaders.GetValueOrDefault(key) + 1;
        }

        return new SegmentReadEpochLease(segmentId, generation, ReleaseReadLease);
    }

    /// <summary>Returns the current number of active read leases guarding <c>(segmentId, generation)</c>.</summary>
    public int GetActiveReaderCount(string segmentId, long generation)
    {
        using (_sync.EnterScope())
        {
            return _activeReaders.GetValueOrDefault((segmentId, generation));
        }
    }

    /// <summary>Gets the number of superseded old segment generations awaiting reader drain and/or grace period expiration.</summary>
    public int PendingReclamationCount
    {
        get
        {
            using (_sync.EnterScope())
            {
                return _pendingReclamations.Count;
            }
        }
    }

    /// <summary>
    /// Compacts or migrates a sealed immutable cold segment to <paramref name="targetStore"/> with full cryptographic
    /// verification, atomic manifest CAS switching, durable <see cref="ColdSegmentStatus.PendingDelete"/> tracking, and
    /// reader-epoch-protected delayed reclamation (R11, R16, §7.4).
    /// </summary>
    /// <remarks>
    /// Per TECHNICAL-SPEC.md §7.4, active <c>TaskBlock</c> ordinals MUST remain stable; passing non-empty
    /// <paramref name="tombstonedOrdinals"/> is rejected unless <paramref name="allowOrdinalRenumberingForArchiveOnly"/>
    /// is explicitly set to <c>true</c> for archive-only compaction.
    /// To preserve 0% false negatives on <see cref="BinaryFuseFilter"/>, pure zero-tombstone migrations preserve the
    /// verified source cold filter verbatim when <paramref name="filterKeyExtractor"/> is null; rewrites without an explicit
    /// <paramref name="filterKeyExtractor"/> cleanly omit the optional cold filter rather than hashing raw payload bytes.
    /// </remarks>
    public async ValueTask<SegmentCompactionResult> CompactOrMigrateSegmentAsync(
        string logicalSegmentId,
        ISegmentStore sourceStore,
        SegmentManifest sourcePhysicalManifest,
        ISegmentStore targetStore,
        string targetStoreId,
        string targetPhysicalSegmentId,
        string targetObjectKey,
        IReadOnlySet<long>? tombstonedOrdinals = null,
        ColdSegmentWriterOptions? writerOptions = null,
        TimeSpan? gracePeriod = null,
        Func<SegmentManifest, CancellationToken, ValueTask<bool>>? deleteOldSegmentCallback = null,
        Func<string, CancellationToken, ValueTask>? faultInjectionHook = null,
        Func<long, ReadOnlyMemory<byte>, ulong>? filterKeyExtractor = null,
        bool allowOrdinalRenumberingForArchiveOnly = false,
        CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(logicalSegmentId);
        ArgumentNullException.ThrowIfNull(sourceStore);
        ArgumentNullException.ThrowIfNull(sourcePhysicalManifest);
        ArgumentNullException.ThrowIfNull(targetStore);
        ArgumentException.ThrowIfNullOrWhiteSpace(targetStoreId);
        ArgumentException.ThrowIfNullOrWhiteSpace(targetPhysicalSegmentId);
        ArgumentException.ThrowIfNullOrWhiteSpace(targetObjectKey);

        var effectiveGrace = gracePeriod ?? TimeSpan.Zero;
        if (effectiveGrace < TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(gracePeriod), "GracePeriod cannot be negative.");
        }

        // WP06-01 (§7.4): Active TaskBlock segments must NEVER silently renumber ordinals!
        var hasTombstones = tombstonedOrdinals is { Count: > 0 };
        if (hasTombstones && !allowOrdinalRenumberingForArchiveOnly)
        {
            throw new InvalidOperationException(
                $"Compacting segment '{logicalSegmentId}' with tombstoned ordinals would renumber ordinals and violate §7.4 ordinal stability. " +
                "Pass allowOrdinalRenumberingForArchiveOnly: true ONLY for archive-only segments not referenced by active TaskBlocks.");
        }

        var currentManifest = await _blockStore.GetSegmentManifestAsync(logicalSegmentId, ct).ConfigureAwait(false)
            ?? throw new KeyNotFoundException($"Segment manifest '{logicalSegmentId}' was not found.");

        if (currentManifest.Status != ColdSegmentStatus.Active)
        {
            throw new InvalidOperationException(
                $"Segment '{logicalSegmentId}' cannot be compacted/migrated while in status '{currentManifest.Status}'.");
        }

        // WP06-01: Verify source physical manifest matches authoritative L2 manifest BEFORE copying!
        if (sourcePhysicalManifest.PartitionId != currentManifest.PartitionId ||
            sourcePhysicalManifest.TotalBytes != currentManifest.TotalBytes ||
            string.IsNullOrWhiteSpace(sourcePhysicalManifest.Sha256Hex) ||
            !string.Equals(
                sourcePhysicalManifest.Sha256Hex.Trim(),
                currentManifest.Sha256Hex.Trim(),
                StringComparison.OrdinalIgnoreCase))
        {
            throw new InvalidDataException(
                $"Source physical manifest for '{logicalSegmentId}' does not match authoritative manifest " +
                $"(expected Partition={currentManifest.PartitionId}, TotalBytes={currentManifest.TotalBytes}, Sha256={currentManifest.Sha256Hex}).");
        }

        SegmentManifest? newPhysicalManifest = null;
        long liveCount = 0;
        long skippedCount = 0;

        try
        {
            // Hold our own read lease on the current generation for the duration of reading the source segment.
            using (AcquireReadLease(logicalSegmentId, currentManifest.Generation))
            {
                var sourceReader = await ColdSegmentReader.OpenAsync(sourceStore, sourcePhysicalManifest, ct: ct)
                    .ConfigureAwait(false);

                var wantsColdFilter = writerOptions?.IncludeColdFilter ?? sourceReader.HasColdFilter;
                BinaryFuseFilter? preservedColdFilter = null;
                var extractKeysDuringCopy = false;

                if (wantsColdFilter)
                {
                    if (filterKeyExtractor is not null)
                    {
                        extractKeysDuringCopy = true;
                    }
                    else if (!hasTombstones && sourceReader.HasColdFilter)
                    {
                        // WP06-01: Pure zero-tombstone migration/recompression preserves the exact verified cold filter verbatim!
                        preservedColdFilter = await sourceReader.ReadColdFilterAsync(ct).ConfigureAwait(false);
                    }
                    // Otherwise (rewriting without canonical filterKeyExtractor): cleanly omit cold filter so readers
                    // fall back to exact L2/L3 lookup — NEVER hash raw payload bytes and poison BinaryFuseFilter!
                }

                var effectiveOpts = new ColdSegmentWriterOptions
                {
                    PageSizeBytes = writerOptions?.PageSizeBytes ?? sourceReader.Header.PageSizeBytes,
                    Codec = writerOptions?.Codec ?? ColdSegmentCodec.Brotli,
                    IncludeColdFilter = extractKeysDuringCopy,
                    ColdFilterBitsPerFingerprint = writerOptions?.ColdFilterBitsPerFingerprint ?? 16,
                    TimeProvider = writerOptions?.TimeProvider ?? _timeProvider,
                    MaxUncompressedPageBytes = writerOptions?.MaxUncompressedPageBytes ?? ColdSegmentFormat.DefaultMaxUncompressedPageBytes,
                };

                using var writer = new ColdSegmentWriter(
                    targetStore,
                    sourcePhysicalManifest.PartitionId,
                    targetPhysicalSegmentId,
                    sourceReader.Header.Layout,
                    sourceReader.Header.SchemaHash,
                    sourceReader.Header.MetadataBytes,
                    effectiveOpts);

                if (sourceReader.PageIndex.Count > 0)
                {
                    for (var p = 0; p < sourceReader.PageIndex.Count; p++)
                    {
                        var page = await sourceReader.ReadPageAsync(p, ct).ConfigureAwait(false);
                        for (var localIdx = 0; localIdx < page.RecordCount; localIdx++)
                        {
                            var ordinal = page.FirstOrdinal + localIdx;
                            if (tombstonedOrdinals is not null && tombstonedOrdinals.Contains(ordinal))
                            {
                                skippedCount++;
                                continue;
                            }

                            var payload = page.GetRecord(localIdx);
                            ulong? filterKey = extractKeysDuringCopy
                                ? filterKeyExtractor!(ordinal, payload)
                                : null;
                            await writer.AppendRecordAsync(payload, filterKey, ct).ConfigureAwait(false);
                            liveCount++;
                        }
                    }
                }
                else
                {
                    // Metadata-only segment (e.g., RangeBlock).
                    liveCount = sourceReader.Footer.RecordCount;
                }

                if (faultInjectionHook is not null)
                {
                    await faultInjectionHook("compact.after_write_before_seal", ct).ConfigureAwait(false);
                }

                long? recordCountOverride = sourceReader.PageIndex.Count == 0 ? liveCount : null;

                // WP06-06: Seal WITHOUT publishing manifest first; verify integrity BEFORE publishing!
                newPhysicalManifest = await writer.CompleteAndSealAsync(
                    logicalRecordCountOverride: recordCountOverride,
                    publishManifest: false,
                    prebuiltColdFilter: preservedColdFilter,
                    ct: ct).ConfigureAwait(false);

                var verifyReader = await ColdSegmentReader.OpenAsync(targetStore, newPhysicalManifest, ct: ct)
                    .ConfigureAwait(false);
                if (verifyReader.Footer.RecordCount != liveCount)
                {
                    throw new InvalidDataException(
                        $"Compacted target segment '{targetPhysicalSegmentId}' record count ({verifyReader.Footer.RecordCount}) does not match expected ({liveCount}).");
                }

                await verifyReader.VerifyIntegrityAsync(verifyAllPages: true, ct: ct).ConfigureAwait(false);

                // Publish target manifest ONLY AFTER full verification succeeds!
                await targetStore.PublishManifestAsync(newPhysicalManifest, ct).ConfigureAwait(false);
            }

            if (faultInjectionHook is not null)
            {
                await faultInjectionHook("compact.after_seal_before_cas", ct).ConfigureAwait(false);
            }

            var now = _timeProvider.GetUtcNow();
            var nextManifest = new ColdSegmentManifestRecord(
                logicalSegmentId,
                currentManifest.PartitionId,
                targetStoreId,
                targetObjectKey,
                newPhysicalManifest.FormatVersion,
                newPhysicalManifest.RecordCount,
                newPhysicalManifest.TotalBytes,
                newPhysicalManifest.Sha256Hex,
                Generation: currentManifest.Generation + 1,
                Status: ColdSegmentStatus.Active,
                SealedAtUtc: newPhysicalManifest.SealedAtUtc,
                UpdatedAtUtc: now,
                TenantId: currentManifest.TenantId);

            var switched = await _blockStore
                .TrySwitchSegmentManifestAsync(logicalSegmentId, currentManifest.Generation, nextManifest, ct)
                .ConfigureAwait(false);

            if (!switched)
            {
                await TryCleanupUncommittedTargetAsync(targetStore, newPhysicalManifest).ConfigureAwait(false);

                var actual = await _blockStore.GetSegmentManifestAsync(logicalSegmentId, ct).ConfigureAwait(false)
                    ?? currentManifest;
                return new SegmentCompactionResult(
                    SwitchedManifest: false,
                    ActiveManifest: actual,
                    NewPhysicalManifest: null,
                    LiveRecordsWritten: liveCount,
                    SkippedTombstoneRecords: skippedCount,
                    OldSegmentQueuedForDelayedGc: false);
            }

            // WP06-06: Persist durable PendingDelete tombstone BEFORE invoking post-CAS fault hook or returning,
            // ensuring crash at compact.after_cas_before_gc leaves durable reclaim metadata in L2!
            var pendingManifestId = GetPendingDeleteManifestId(logicalSegmentId, currentManifest.Generation);
            var pendingDeleteRecord = currentManifest with
            {
                SegmentId = pendingManifestId,
                Status = ColdSegmentStatus.PendingDelete,
                UpdatedAtUtc = now,
            };
            await _blockStore
                .TrySwitchSegmentManifestAsync(pendingManifestId, expectedGeneration: 0, pendingDeleteRecord, ct)
                .ConfigureAwait(false);

            if (faultInjectionHook is not null)
            {
                await faultInjectionHook("compact.after_cas_before_gc", ct).ConfigureAwait(false);
            }

            var deleteAction = deleteOldSegmentCallback ??
                (sourceStore is ISegmentReclaimer sourceReclaimer
                    ? (m, token) => sourceReclaimer.DeleteSealedSegmentAsync(m, token)
                    : null);

            var queuedForGc = false;
            if (deleteAction is not null)
            {
                using (_sync.EnterScope())
                {
                    _pendingReclamations.Add(new PendingOldSegmentReclamation(
                        logicalSegmentId,
                        currentManifest.Generation,
                        pendingManifestId,
                        sourcePhysicalManifest,
                        now + effectiveGrace,
                        deleteAction));
                }

                queuedForGc = true;
            }

            return new SegmentCompactionResult(
                SwitchedManifest: true,
                ActiveManifest: nextManifest,
                NewPhysicalManifest: newPhysicalManifest,
                LiveRecordsWritten: liveCount,
                SkippedTombstoneRecords: skippedCount,
                OldSegmentQueuedForDelayedGc: queuedForGc);
        }
        catch
        {
            // Clean up any verified-or-sealed uncommitted target segment if pre-CAS verification/fault/cancellation failed!
            if (newPhysicalManifest is not null)
            {
                var latest = await TryGetManifestQuietlyAsync(logicalSegmentId).ConfigureAwait(false);
                if (latest is null || latest.Generation == currentManifest.Generation)
                {
                    await TryCleanupUncommittedTargetAsync(targetStore, newPhysicalManifest).ConfigureAwait(false);
                }
            }

            throw;
        }
    }

    /// <summary>
    /// Reclaims superseded old physical segments ONLY when their active reader count for
    /// <c>(SegmentId, OldGeneration)</c> has dropped to 0 AND their configured grace period has elapsed (R16).
    /// Atomically marks eligible generations retiring before physical deletion so no concurrent reader can acquire a lease
    /// mid-deletion, deletes durable <see cref="ColdSegmentStatus.PendingDelete"/> tombstones upon success, and requeues
    /// ALL remaining unprocessed eligible segments on error or cancellation.
    /// </summary>
    public async ValueTask<int> TryReclaimEligibleOldSegmentsAsync(CancellationToken ct = default)
    {
        var now = _timeProvider.GetUtcNow();
        var eligible = new List<PendingOldSegmentReclamation>();

        using (_sync.EnterScope())
        {
            for (var i = _pendingReclamations.Count - 1; i >= 0; i--)
            {
                var item = _pendingReclamations[i];
                var key = (item.LogicalSegmentId, item.OldGeneration);
                if (_activeReaders.GetValueOrDefault(key) == 0 &&
                    !_retiringSegments.Contains(key) &&
                    now >= item.EligibleDeleteAtUtc)
                {
                    // WP06-06: Atomically retire under _sync while activeReaders == 0!
                    _retiringSegments.Add(key);
                    eligible.Add(item);
                    _pendingReclamations.RemoveAt(i);
                }
            }
        }

        var reclaimed = 0;
        for (var i = 0; i < eligible.Count; i++)
        {
            var item = eligible[i];
            var key = (item.LogicalSegmentId, item.OldGeneration);
            try
            {
                ct.ThrowIfCancellationRequested();
                await item.DeleteAction(item.OldPhysicalManifest, ct).ConfigureAwait(false);

                if (!string.IsNullOrEmpty(item.PendingDeleteManifestId))
                {
                    await _blockStore
                        .DeletePendingSegmentManifestAsync(item.PendingDeleteManifestId, item.OldGeneration, ct)
                        .ConfigureAwait(false);
                }

                using (_sync.EnterScope())
                {
                    _retiringSegments.Remove(key);
                }

                reclaimed++;
            }
            catch
            {
                // WP06-06: Requeue item[i] AND ALL remaining eligible[i+1..], un-retiring each so none are dropped!
                using (_sync.EnterScope())
                {
                    for (var j = i; j < eligible.Count; j++)
                    {
                        var remaining = eligible[j];
                        _retiringSegments.Remove((remaining.LogicalSegmentId, remaining.OldGeneration));
                        _pendingReclamations.Add(remaining);
                    }
                }

                throw;
            }
        }

        return reclaimed;
    }

    private void ReleaseReadLease(string segmentId, long generation)
    {
        var key = (segmentId, generation);
        using (_sync.EnterScope())
        {
            if (!_activeReaders.TryGetValue(key, out var count))
            {
                return;
            }

            if (count <= 1)
            {
                _activeReaders.Remove(key);
            }
            else
            {
                _activeReaders[key] = count - 1;
            }
        }
    }

    private async ValueTask<ColdSegmentManifestRecord?> TryGetManifestQuietlyAsync(string logicalSegmentId)
    {
        try
        {
            return await _blockStore.GetSegmentManifestAsync(logicalSegmentId, CancellationToken.None)
                .ConfigureAwait(false);
        }
        catch
        {
            return null;
        }
    }

    private static async ValueTask TryCleanupUncommittedTargetAsync(
        ISegmentStore targetStore,
        SegmentManifest targetManifest)
    {
        if (targetStore is ISegmentReclaimer targetReclaimer)
        {
            try
            {
                await targetReclaimer.DeleteSealedSegmentAsync(targetManifest, CancellationToken.None)
                    .ConfigureAwait(false);
            }
            catch
            {
                // Best-effort cleanup of uncommitted target segment.
            }
        }
    }

    private sealed record PendingOldSegmentReclamation(
        string LogicalSegmentId,
        long OldGeneration,
        string PendingDeleteManifestId,
        SegmentManifest OldPhysicalManifest,
        DateTimeOffset EligibleDeleteAtUtc,
        Func<SegmentManifest, CancellationToken, ValueTask<bool>> DeleteAction);
}
