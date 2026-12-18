using Crawler.Abstractions.Execution;
using Crawler.Abstractions.Identifiers;
using Crawler.Abstractions.StateMachines;

namespace Crawler.Abstractions.Frontier;

/// <summary>
/// Transparent Frontier task storage representation (TECHNICAL-SPEC.md §7.4).
/// Affects storage layout ONLY — execution, deduplication, and override semantics MUST remain 100% identical to <see cref="ExplicitTask"/>.
/// </summary>
public enum TaskStorageLayout
{
    /// <summary>Normal default: individual L2 rows in <c>runtime.task</c> with immutable <see cref="TaskSpec"/>.</summary>
    ExplicitTask = 0,

    /// <summary>L3 cold segment storing an immutable shared template plus compact per-ordinal parameter rows.</summary>
    TemplateBlock = 1,

    /// <summary>L3 cold block storing an explicit bounded <c>[Start, EndInclusive, Step]</c> range plus deterministic template and snapshot version.</summary>
    RangeBlock = 2,

    /// <summary>L3 cold segment storing heterogeneous variable-length <see cref="TaskSpec"/> records with page-local 32-bit offset tables.</summary>
    PackedSpecBlock = 3,
}

/// <summary>
/// Per-page compression codec for immutable L3 cold segments (TECHNICAL-SPEC.md §7.1, §7.4).
/// </summary>
public enum ColdSegmentCodec
{
    /// <summary>Raw uncompressed page bytes (also selected automatically for high-entropy pages).</summary>
    None = 0,

    /// <summary>Brotli-compressed page payload with bounded decompression verification.</summary>
    Brotli = 1,
}

/// <summary>
/// Authoritative lifecycle status of a cold task block registered in <c>frontier.block</c> (§7.2–§7.4).
/// </summary>
public enum TaskBlockStatus
{
    /// <summary>Block segment is still staging and not yet eligible for expansion.</summary>
    Staging = 0,

    /// <summary>Block segment is sealed, verified, and ready for cursor-driven batch expansion.</summary>
    Sealed = 1,

    /// <summary>Block is actively expanding batches into L2 <c>runtime.task</c> rows.</summary>
    Expanding = 2,

    /// <summary>All ordinals in <c>[0, TotalOrdinals)</c> have been expanded.</summary>
    Completed = 3,

    /// <summary>Block has been cancelled and will not expand further ordinals.</summary>
    Cancelled = 4,

    /// <summary>Block has been compacted or migrated into a successor generation.</summary>
    Compacted = 5,
}

/// <summary>
/// Single-ordinal override mutation applied to a cold or already-expanded block ordinal (TECHNICAL-SPEC.md §7.4, R18).
/// </summary>
public enum BlockOrdinalOverrideKind
{
    /// <summary>Cancels the target ordinal (skips expansion when cold; cancels materialized non-terminal task when expanded).</summary>
    Cancel = 0,

    /// <summary>Overrides the scheduling <see cref="PriorityClass"/> of the target ordinal.</summary>
    Reprioritize = 1,

    /// <summary>Defers or updates the earliest <c>DueAtUtc</c> timestamp of the target ordinal.</summary>
    DeferDue = 2,
}

/// <summary>
/// Authoritative lifecycle status of a durable L3 segment manifest record in <c>frontier.segment_manifest</c> (§7.3, R16).
/// </summary>
public enum ColdSegmentStatus
{
    /// <summary>Segment generation is active and readable.</summary>
    Active = 0,

    /// <summary>Segment has been superseded by a newer compacted or migrated generation.</summary>
    Migrated = 1,

    /// <summary>Segment is marked for delayed physical deletion once active read leases drain.</summary>
    PendingDelete = 2,
}

/// <summary>
/// Authoritative L2 manifest tracking a sealed L3 cold task block and its atomic expansion cursor (TECHNICAL-SPEC.md §7.2, §7.4).
/// </summary>
public sealed record TaskBlockManifest(
    string BlockId,
    RunId RunId,
    TenantId TenantId,
    PartitionId PartitionId,
    string SourceId,
    TaskStorageLayout Layout,
    string SegmentId,
    string StoreId,
    long Generation,
    long TotalOrdinals,
    long CursorOrdinal,
    PriorityClass PriorityClass,
    DateTimeOffset? DefaultDueAtUtc,
    string Sha256Hex,
    string SchemaHash,
    TaskBlockStatus Status,
    DateTimeOffset CreatedAtUtc,
    DateTimeOffset UpdatedAtUtc);

/// <summary>
/// Durable per-ordinal override entry persisted in <c>frontier.block_override</c> and atomically reconciled with
/// materialized <c>runtime.task</c> rows when <see cref="Ordinal"/> has already been expanded (TECHNICAL-SPEC.md §7.4, R18).
/// </summary>
public sealed record BlockOrdinalOverride(
    string BlockId,
    TenantId TenantId,
    long Ordinal,
    BlockOrdinalOverrideKind Kind,
    PriorityClass? NewPriority,
    DateTimeOffset? NewDueAtUtc,
    long Revision,
    DateTimeOffset CreatedAtUtc);

/// <summary>
/// Single decoded task entry produced from a cold block page together with its exact canonical <see cref="DedupKey"/>.
/// </summary>
public sealed record DecodedBlockTask(
    long Ordinal,
    TaskSpec Spec,
    DedupKey CanonicalKey);

/// <summary>
/// Atomic batch expansion result returned by <see cref="ITaskBlockStore.ExpandBlockBatchAsync"/>.
/// </summary>
public sealed record BlockExpansionResult(
    string BlockId,
    long FromOrdinal,
    long ToOrdinalExclusive,
    long NewCursorOrdinal,
    long NewGeneration,
    IReadOnlyList<GlobalTaskId> MaterializedTaskIds,
    int SkippedCancelledCount,
    int SkippedDuplicateCount,
    bool BlockCompleted);

/// <summary>
/// Authoritative versioned L3 segment manifest record stored in <c>frontier.segment_manifest</c> supporting
/// optimistic compare-and-swap generation switching during compaction and migration (TECHNICAL-SPEC.md §7.3, R12, R16).
/// </summary>
public sealed record ColdSegmentManifestRecord(
    string SegmentId,
    PartitionId PartitionId,
    string StoreId,
    string ObjectKey,
    int FormatVersion,
    long RecordCount,
    long TotalBytes,
    string Sha256Hex,
    long Generation,
    ColdSegmentStatus Status,
    DateTimeOffset SealedAtUtc,
    DateTimeOffset UpdatedAtUtc,
    TenantId? TenantId = null);

/// <summary>
/// Single locally spooled task completion record written during temporary L2 unavailability (TECHNICAL-SPEC.md §7.2, R11).
/// Local spool records are NEVER success confirmations; reconciliation MUST pass through authoritative
/// <see cref="Ports.IFrontierStore.CommitBatchAsync"/> with full lease/epoch fencing.
/// </summary>
public sealed record LocalSpoolRecord(
    long SpoolSeq,
    RunId RunId,
    GlobalTaskId TaskId,
    AttemptEpoch LeaseEpoch,
    WorkerId WorkerId,
    TaskState OutcomeState,
    string? ResultPayloadJson,
    string? ErrorMessage,
    uint Crc32,
    string Sha256Hex,
    DateTimeOffset WrittenAtUtc,
    PartitionId PartitionId = default,
    PolicyRevision ExpectedRunRevision = default,
    string? IdempotencyKey = null,
    ErrorCategory ErrorCategory = ErrorCategory.None);

/// <summary>
/// Honest reconciliation summary produced when replaying a local spool through authoritative L2 Frontier commit fencing (§7.2, R11).
/// </summary>
public sealed record SpoolReconciliationSummary(
    int TotalFrames,
    int CommittedCount,
    int FencedRejectedCount,
    long TruncatedCorruptTailBytes,
    int IdempotentReplayCount = 0);
