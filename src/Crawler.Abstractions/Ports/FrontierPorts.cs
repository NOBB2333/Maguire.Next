using Crawler.Abstractions.Execution;
using Crawler.Abstractions.Identifiers;
using Crawler.Abstractions.StateMachines;

namespace Crawler.Abstractions.Ports;

/// <summary>
/// Authoritatively leased task handed from L2 Frontier storage to a Worker with fencing <see cref="LeaseEpoch"/>.
/// </summary>
public sealed record ClaimedTask(
    GlobalTaskId TaskId,
    RunId RunId,
    PartitionId PartitionId,
    AttemptEpoch LeaseEpoch,
    DateTimeOffset LeaseUntilUtc,
    TaskSpec Spec,
    int AttemptCount);

/// <summary>
/// Single task submission item combining durable <see cref="TaskSpec"/> with its exact <see cref="DedupKey"/>.
/// </summary>
public sealed record TaskSubmissionItem(
    TaskSpec Spec,
    DedupKey? DedupKey = null);

/// <summary>
/// Per-item acknowledgment returned by <see cref="IFrontierStore.SubmitAsync"/>.
/// </summary>
public sealed record TaskSubmissionResult(
    GlobalTaskId? TaskId,
    bool Accepted,
    bool IsDuplicate,
    string? RejectionReason = null);

/// <summary>
/// Single task commit record within an atomic batch commit (TECHNICAL-SPEC.md §5.2, §8.1).
/// </summary>
public sealed record CommitBatchItem(
    GlobalTaskId TaskId,
    AttemptEpoch LeaseEpoch,
    WorkerId WorkerId,
    TaskExecutionOutcome Outcome,
    string IdempotencyKey);

/// <summary>
/// Batch commit request verified by task lease epoch and Run policy fence.
/// </summary>
public sealed record CommitBatchRequest(
    RunId RunId,
    PartitionId PartitionId,
    PolicyRevision ExpectedRunRevision,
    IReadOnlyList<CommitBatchItem> Items,
    long? PartitionOwnerEpoch = null);

/// <summary>
/// Per-item commit outcome reporting fencing acceptance and atomic fan-out counts.
/// </summary>
public sealed record CommitItemResult(
    GlobalTaskId TaskId,
    bool Accepted,
    TaskState ResultingState,
    int AcceptedChildTasks,
    int DuplicateChildTasks,
    string? RejectionReason = null);

/// <summary>
/// Lease renewal tuple specifying task identity and expected fencing epoch.
/// </summary>
public sealed record LeaseRenewalItem(
    GlobalTaskId TaskId,
    AttemptEpoch LeaseEpoch);

/// <summary>
/// Per-item lease renewal confirmation (TECHNICAL-SPEC.md §12.4).
/// </summary>
public sealed record LeaseRenewalResult(
    GlobalTaskId TaskId,
    bool Renewed,
    DateTimeOffset? NewLeaseUntilUtc,
    string? RejectionReason = null);

/// <summary>
/// Honest progress snapshot without fabricated total percentages when total work is dynamically discovered (TECHNICAL-SPEC.md §4.4).
/// </summary>
public sealed record FrontierProgressSnapshot(
    RunId RunId,
    long Discovered,
    long Admitted,
    long Duplicate,
    long Blocked,
    long Ready,
    long Leased,
    long Active,
    long RetryWait,
    long Succeeded,
    long Dead,
    long Cancelled,
    long Unexpanded,
    long TransferPending,
    DateTimeOffset? OldestReadyAtUtc,
    bool AllProducersSealed);

/// <summary>
/// Authoritative L2 Frontier persistence contract (TECHNICAL-SPEC.md §4.2, §5.2, §8.1).
/// </summary>
public interface IFrontierStore
{
    /// <summary>Submits a batch of tasks with exact deduplication and per-item acknowledgment.</summary>
    ValueTask<IReadOnlyList<TaskSubmissionResult>> SubmitAsync(
        RunId runId,
        PartitionId partitionId,
        IReadOnlyList<TaskSubmissionItem> items,
        CancellationToken ct = default);

    /// <summary>Claims up to <paramref name="maxCount"/> ready tasks for a worker with monotonic lease epochs.</summary>
    ValueTask<IReadOnlyList<ClaimedTask>> ClaimBatchAsync(
        RunId runId,
        PartitionId partitionId,
        WorkerId workerId,
        int maxCount,
        TimeSpan leaseDuration,
        CancellationToken ct = default);

    /// <summary>Renews active leases checking owner and fencing epoch, returning per-item results.</summary>
    ValueTask<IReadOnlyList<LeaseRenewalResult>> RenewLeasesAsync(
        WorkerId workerId,
        IReadOnlyList<LeaseRenewalItem> items,
        TimeSpan leaseExtension,
        CancellationToken ct = default);

    /// <summary>Atomically verifies lease epochs and commits task outcomes, child tasks, results, checkpoints, and outbox events.</summary>
    ValueTask<IReadOnlyList<CommitItemResult>> CommitBatchAsync(
        CommitBatchRequest request,
        CancellationToken ct = default);

    /// <summary>Explicitly releases leased tasks back to Ready (e.g., on worker drain or hard pause).</summary>
    ValueTask<int> ReleaseAsync(
        WorkerId workerId,
        IReadOnlyList<LeaseRenewalItem> items,
        CancellationToken ct = default);

    /// <summary>Transitions tasks whose authoritative leases have expired back to eligible Ready state.</summary>
    ValueTask<int> RecoverExpiredLeasesAsync(
        PartitionId partitionId,
        int maxCount,
        CancellationToken ct = default);

    /// <summary>Queries the authoritative progress counters and producer seal status for a Run.</summary>
    ValueTask<FrontierProgressSnapshot> GetProgressAsync(RunId runId, CancellationToken ct = default);
}

/// <summary>
/// Allocator for cross-process unique positive 64-bit <see cref="GlobalTaskId"/> values (Hi/Lo default, Snowflake/UUIDv7 replaceable per §6.1.2).
/// </summary>
public interface IIdAllocator
{
    /// <summary>Allocates a single unique <see cref="GlobalTaskId"/>.</summary>
    ValueTask<GlobalTaskId> NextTaskIdAsync(string idNamespace, CancellationToken ct = default);

    /// <summary>Allocates a batch of <paramref name="count"/> unique <see cref="GlobalTaskId"/> values.</summary>
    ValueTask<IReadOnlyList<GlobalTaskId>> AllocateTaskIdsAsync(string idNamespace, int count, CancellationToken ct = default);
}

/// <summary>
/// Exact deduplication key index verifying complete canonical keys under fingerprint collisions (TECHNICAL-SPEC.md §6.3, R10).
/// </summary>
public interface IExactKeyIndex
{
    /// <summary>Checks exact presence of <paramref name="key"/> using full canonical key verification.</summary>
    ValueTask<bool> ContainsAsync(DedupKey key, CancellationToken ct = default);

    /// <summary>Atomically inserts <paramref name="key"/> associated with <paramref name="taskId"/> if absent.</summary>
    ValueTask<bool> TryAddAsync(DedupKey key, GlobalTaskId taskId, CancellationToken ct = default);

    /// <summary>Batch atomic exact-dedup insert returning per-item acceptance flags.</summary>
    ValueTask<IReadOnlyList<bool>> TryAddBatchAsync(
        IReadOnlyList<(DedupKey Key, GlobalTaskId TaskId)> entries,
        CancellationToken ct = default);
}

/// <summary>
/// Immutable probabilistic negative-lookup acceleration filter attached to sealed L3 cold segments (TECHNICAL-SPEC.md §6.2.4, P08).
/// Positive hits MUST fall through to <see cref="IExactKeyIndex"/>; never used alone to skip work.
/// </summary>
public interface IReadOnlySegmentFilter
{
    /// <summary>Gets the binary filter format version.</summary>
    int FormatVersion { get; }

    /// <summary>Gets the number of exact keys encoded into this sealed filter.</summary>
    long KeyCount { get; }

    /// <summary>Gets the configured target false-positive probability.</summary>
    double TargetFalsePositiveRate { get; }

    /// <summary>Returns <see langword="false"/> only when the fingerprint is guaranteed absent from the sealed segment.</summary>
    bool MightContain(UInt128 fingerprint128);
}

/// <summary>
/// Bounded local hot-key exact cache (never an unbounded per-worker copy of the full working set per §6.2.1, §6.3).
/// </summary>
public interface IMutableKeyCache
{
    /// <summary>Gets the hard maximum entry capacity of the cache.</summary>
    int Capacity { get; }

    /// <summary>Gets the current number of cached entries.</summary>
    int Count { get; }

    /// <summary>Attempts to retrieve an exact cached mapping for <paramref name="key"/>.</summary>
    bool TryGet(DedupKey key, out GlobalTaskId taskId);

    /// <summary>Inserts or updates an exact mapping while respecting <see cref="Capacity"/>.</summary>
    void Put(DedupKey key, GlobalTaskId taskId);

    /// <summary>Clears all cached entries.</summary>
    void Clear();
}
