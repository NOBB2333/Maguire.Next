using Crawler.Abstractions.Identifiers;
using Crawler.Abstractions.Ports;

namespace Crawler.Abstractions.Frontier;

/// <summary>
/// Authoritative L2 persistence port for L3 cold task block manifests, concurrent ordinal overrides,
/// atomic cursor-fenced block batch expansion, and compare-and-swap cold segment manifest switching
/// (TECHNICAL-SPEC.md §7.2–§7.4, R11, R16, R18).
/// </summary>
public interface ITaskBlockStore
{
    /// <summary>
    /// Idempotently registers a sealed cold task block manifest in <c>frontier.block</c> and records its unexpanded
    /// ordinal count on the Run's partition counters inside a single ACID transaction.
    /// </summary>
    ValueTask<TaskBlockManifest> RegisterSealedBlockAsync(
        TaskBlockManifest manifest,
        CancellationToken ct = default);

    /// <summary>
    /// Retrieves a registered task block manifest strictly scoped by <paramref name="tenantId"/> and <paramref name="blockId"/>,
    /// or <see langword="null"/> if absent.
    /// </summary>
    ValueTask<TaskBlockManifest?> GetBlockAsync(
        TenantId tenantId,
        string blockId,
        CancellationToken ct = default);

    /// <summary>
    /// Lists expandable cold task blocks belonging to <paramref name="runId"/> ordered by priority and due time.
    /// </summary>
    ValueTask<IReadOnlyList<TaskBlockManifest>> ListExpandableBlocksAsync(
        RunId runId,
        int limit = 100,
        CancellationToken ct = default);

    /// <summary>
    /// Atomically persists an ordinal override into <c>frontier.block_override</c> AND, when
    /// <c>override.Ordinal &lt; cursor_ordinal</c> (already materialized), atomically applies the cancel, reprioritize,
    /// or defer mutation to the materialized <c>runtime.task</c> row inside the SAME ACID transaction (R18).
    /// </summary>
    ValueTask<BlockOrdinalOverride> ApplyOrdinalOverrideAsync(
        BlockOrdinalOverride @override,
        CancellationToken ct = default);

    /// <summary>
    /// Atomically expands a contiguous decoded ordinal batch <c>[fromOrdinal, fromOrdinal + decodedBatch.Count)</c>
    /// inside a single ACID transaction: locks <c>runtime.run FOR SHARE</c>, locks <c>frontier.block FOR UPDATE</c>
    /// verifying <paramref name="expectedGeneration"/> and <c>cursor_ordinal == fromOrdinal</c>, applies any
    /// <c>frontier.block_override</c> entries, inserts non-cancelled unique tasks with <c>UNIQUE(block_id, block_ordinal)</c>
    /// and exact <c>frontier.key_index</c> deduplication, advances <c>cursor_ordinal</c> and <c>generation</c>,
    /// and updates Run partition counters (R11, R18).
    /// </summary>
    ValueTask<BlockExpansionResult> ExpandBlockBatchAsync(
        TenantId tenantId,
        string blockId,
        long expectedGeneration,
        long fromOrdinal,
        IReadOnlyList<DecodedBlockTask> decodedBatch,
        CancellationToken ct = default);

    /// <summary>
    /// Atomically registers (<paramref name="expectedGeneration"/> == 0) or compare-and-swap switches
    /// (<paramref name="expectedGeneration"/> &gt; 0) a cold segment manifest record in <c>frontier.segment_manifest</c>
    /// for crash-safe compaction and migration (TECHNICAL-SPEC.md §7.3, R16).
    /// </summary>
    ValueTask<bool> TrySwitchSegmentManifestAsync(
        string segmentId,
        long expectedGeneration,
        ColdSegmentManifestRecord nextManifest,
        CancellationToken ct = default);

    /// <summary>
    /// Retrieves the authoritative cold segment manifest record for <paramref name="segmentId"/>, or <see langword="null"/> if absent.
    /// </summary>
    ValueTask<ColdSegmentManifestRecord?> GetSegmentManifestAsync(
        string segmentId,
        CancellationToken ct = default);

    /// <summary>
    /// Lists durable cold segment manifest records filtered by optional <paramref name="partitionId"/>,
    /// <paramref name="status"/>, and <paramref name="tenantId"/> isolation scope.
    /// </summary>
    ValueTask<IReadOnlyList<ColdSegmentManifestRecord>> ListSegmentManifestsAsync(
        PartitionId? partitionId = null,
        ColdSegmentStatus? status = null,
        int limit = 100,
        TenantId? tenantId = null,
        CancellationToken ct = default);

    /// <summary>
    /// Atomically transitions a cold segment manifest generation to <see cref="ColdSegmentStatus.PendingDelete"/>
    /// guarded by <paramref name="expectedGeneration"/>.
    /// </summary>
    ValueTask<bool> MarkSegmentPendingDeleteAsync(
        string segmentId,
        long expectedGeneration,
        CancellationToken ct = default);

    /// <summary>
    /// Atomically removes a <see cref="ColdSegmentStatus.PendingDelete"/> segment manifest entry guarded by
    /// <paramref name="expectedGeneration"/> after physical storage reclamation completes.
    /// </summary>
    ValueTask<bool> DeletePendingSegmentManifestAsync(
        string segmentId,
        long expectedGeneration,
        CancellationToken ct = default);
}

/// <summary>
/// Optional physical segment reclamation port implemented by <see cref="ISegmentStore"/> backends supporting
/// epoch-gated delayed deletion of compacted or migrated segments (TECHNICAL-SPEC.md §7.3, R16).
/// </summary>
public interface ISegmentReclaimer
{
    /// <summary>
    /// Idempotently deletes the physical sealed segment and its manifest artifact once all active read leases have drained.
    /// </summary>
    ValueTask<bool> DeleteSealedSegmentAsync(
        SegmentManifest manifest,
        CancellationToken ct = default);
}
