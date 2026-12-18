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
    int AttemptCount,
    PolicyRevision RunRevision = default);

/// <summary>
/// Single task submission item combining durable <see cref="TaskSpec"/> with its exact <see cref="DedupKey"/>.
/// </summary>
public sealed record TaskSubmissionItem(
    TaskSpec Spec,
    DedupKey? DedupKey = null,
    GlobalTaskId? ExplicitTaskId = null,
    TaskState InitialState = TaskState.Ready,
    int MaxAttempts = 3);

/// <summary>
/// Categorized admission outcome for a single submitted task.
/// </summary>
public enum TaskSubmissionStatus
{
    /// <summary>Task was newly accepted and persisted.</summary>
    Accepted = 0,

    /// <summary>Task matched an existing exact deduplication key and was suppressed.</summary>
    Duplicate = 1,

    /// <summary>Task was rejected due to Run state, validation, or policy constraints.</summary>
    Rejected = 2,
}

/// <summary>
/// Per-item acknowledgment returned by <see cref="IFrontierStore.SubmitAsync"/>.
/// </summary>
public sealed record TaskSubmissionResult(
    GlobalTaskId? TaskId,
    bool Accepted,
    bool IsDuplicate,
    string? RejectionReason = null)
{
    /// <summary>Gets the normalized admission status for this item.</summary>
    public TaskSubmissionStatus Status => Accepted
        ? TaskSubmissionStatus.Accepted
        : IsDuplicate
            ? TaskSubmissionStatus.Duplicate
            : TaskSubmissionStatus.Rejected;
}

/// <summary>
/// Categorized fencing and commit outcome for a single item inside <see cref="IFrontierStore.CommitBatchAsync"/>.
/// </summary>
public enum CommitItemStatus
{
    /// <summary>Commit passed all lease and Run policy fences and persisted atomically.</summary>
    Accepted = 0,

    /// <summary>Commit matched an already-committed attempt with the same worker, epoch, and idempotency key.</summary>
    IdempotentReplay = 1,

    /// <summary>Commit was rejected due to stale epoch, mismatched owner, expired lease, or Run pause/cancel fence (R03).</summary>
    FencedRejected = 2,

    /// <summary>Target task identifier was not found in the specified Run.</summary>
    NotFound = 3,
}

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
    string? RejectionReason = null,
    CommitItemStatus Status = CommitItemStatus.Accepted);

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
/// Durable half-open identifier block [<see cref="StartId"/>, <see cref="EndExclusive"/>) reserved by an <see cref="IIdRangeAuthority"/>
/// for Hi/Lo <see cref="GlobalTaskId"/> allocation (TECHNICAL-SPEC.md §6.1.2).
/// </summary>
public readonly record struct IdRange
{
    /// <summary>Initializes a validated half-open identifier block.</summary>
    public IdRange(long startId, long endExclusive)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(startId);
        if (endExclusive <= startId)
        {
            throw new ArgumentOutOfRangeException(
                nameof(endExclusive),
                endExclusive,
                $"EndExclusive ({endExclusive}) must be strictly greater than StartId ({startId}).");
        }

        StartId = startId;
        EndExclusive = endExclusive;
    }

    /// <summary>Gets the inclusive starting task ID (&gt; 0).</summary>
    public long StartId { get; }

    /// <summary>Gets the exclusive ending task ID (&gt; <see cref="StartId"/>).</summary>
    public long EndExclusive { get; }

    /// <summary>Gets the total number of IDs in this block.</summary>
    public long Count => EndExclusive - StartId;
}

/// <summary>
/// Durable monotonic ID range authority backing Hi/Lo <see cref="IIdAllocator"/> implementations (TECHNICAL-SPEC.md §6.1.2).
/// </summary>
public interface IIdRangeAuthority
{
    /// <summary>
    /// Atomically reserves a strictly monotonic half-open range of <paramref name="blockSize"/> positive 64-bit IDs
    /// for <paramref name="idNamespace"/> and commits before returning.
    /// </summary>
    ValueTask<IdRange> AllocateRangeAsync(string idNamespace, long blockSize, CancellationToken ct = default);
}

/// <summary>
/// Exception thrown when a control-plane Run transition fails optimistic <see cref="PolicyRevision"/> compare-and-swap fencing.
/// </summary>
public sealed class PolicyRevisionMismatchException : InvalidOperationException
{
    /// <summary>Initializes a new instance of <see cref="PolicyRevisionMismatchException"/>.</summary>
    public PolicyRevisionMismatchException()
        : base("Run policy revision mismatch.")
    {
    }

    /// <summary>Initializes a new instance of <see cref="PolicyRevisionMismatchException"/> with a custom message.</summary>
    public PolicyRevisionMismatchException(string message)
        : base(message)
    {
    }

    /// <summary>Initializes a new instance of <see cref="PolicyRevisionMismatchException"/> with a message and inner exception.</summary>
    public PolicyRevisionMismatchException(string message, Exception innerException)
        : base(message, innerException)
    {
    }

    /// <summary>Initializes a new instance of <see cref="PolicyRevisionMismatchException"/> with revision diagnostics.</summary>
    public PolicyRevisionMismatchException(RunId runId, PolicyRevision expectedRevision, PolicyRevision actualRevision)
        : base($"Policy revision mismatch for Run '{runId}': expected {expectedRevision}, actual {actualRevision}.")
    {
        RunId = runId;
        ExpectedRevision = expectedRevision;
        ActualRevision = actualRevision;
    }

    /// <summary>Gets the Run identifier whose revision failed comparison.</summary>
    public RunId RunId { get; }

    /// <summary>Gets the caller's expected revision.</summary>
    public PolicyRevision ExpectedRevision { get; }

    /// <summary>Gets the authoritative revision persisted in storage.</summary>
    public PolicyRevision ActualRevision { get; }
}

/// <summary>
/// Authoritative durable task record returned by Frontier query operations.
/// </summary>
public sealed record TaskRecord(
    GlobalTaskId TaskId,
    RunId RunId,
    PartitionId PartitionId,
    TaskState State,
    long LeaseEpoch,
    WorkerId? LeaseOwner,
    DateTimeOffset? LeaseUntilUtc,
    DateTimeOffset AvailableAtUtc,
    int AttemptCount,
    int MaxAttempts,
    TaskSpec Spec,
    DateTimeOffset CreatedAtUtc,
    DateTimeOffset UpdatedAtUtc);

/// <summary>
/// Authoritative persisted business result record returned by Frontier result queries.
/// </summary>
public sealed record StoredResultRecord(
    long ResultSequence,
    RunId RunId,
    GlobalTaskId TaskId,
    string ResultKey,
    string SchemaName,
    int SchemaVersion,
    ReadOnlyMemory<byte> PayloadUtf8,
    string? BusinessKey,
    string? ContentHash,
    DateTimeOffset CreatedAtUtc);

/// <summary>
/// Authoritative persisted checkpoint record for a durable task.
/// </summary>
public sealed record StoredCheckpointRecord(
    GlobalTaskId TaskId,
    string CheckpointKind,
    long Version,
    ReadOnlyMemory<byte> PayloadUtf8,
    string? Cursor,
    DateTimeOffset UpdatedAtUtc);

/// <summary>
/// Authoritative ingress producer registration and seal status controlling unknown-total Run completion (TECHNICAL-SPEC.md §5.2).
/// </summary>
public sealed record ProducerRecord(
    RunId RunId,
    string ProducerId,
    long Generation,
    bool IsSealed,
    DateTimeOffset? SealedAtUtc,
    DateTimeOffset UpdatedAtUtc);

/// <summary>
/// Outcome of attempting to finalize a finite Run after evaluating producer seals, pending work, and terminal failure counts.
/// </summary>
public sealed record RunFinalizationResult(
    bool Finalized,
    RunState ResultingState,
    PolicyRevision ResultingRevision,
    string? BlockingReason = null);

/// <summary>
/// Keyset-paginated filter for querying durable tasks belonging to a Run.
/// </summary>
public sealed record TaskQueryFilter(
    RunId RunId,
    TaskState? State = null,
    GlobalTaskId? AfterTaskId = null,
    int Limit = 100);

/// <summary>
/// Keyset-paginated filter for querying persisted results belonging to a Run.
/// </summary>
public sealed record ResultQueryFilter(
    RunId RunId,
    GlobalTaskId? TaskId = null,
    string? BusinessKey = null,
    long? AfterSequence = null,
    int Limit = 100);

/// <summary>
/// Outcome of an audited task replay request preserving immutable prior attempt history (TECHNICAL-SPEC.md §5.1, §13.1).
/// </summary>
public sealed record ReplayTaskResult(
    GlobalTaskId TaskId,
    bool Replayed,
    TaskState ResultingState,
    int NewMaxAttempts,
    string? RejectionReason = null);

/// <summary>
/// Authoritative L2 Frontier persistence contract (TECHNICAL-SPEC.md §4.2, §5.2, §8.1).
/// </summary>
public interface IFrontierStore
{
    /// <summary>Creates a new Run idempotently pinned to a Spider package version and optional initial tasks.</summary>
    ValueTask<RunRecord> CreateRunAsync(
        CreateRunRequest request,
        RunId? explicitRunId = null,
        bool startImmediately = true,
        CancellationToken ct = default);

    /// <summary>Retrieves the authoritative control record for <paramref name="runId"/>, or <see langword="null"/> if not found.</summary>
    ValueTask<RunRecord?> GetRunAsync(RunId runId, CancellationToken ct = default);

    /// <summary>Initiates a durable pause transition with optimistic <paramref name="expectedRevision"/> fencing.</summary>
    ValueTask<RunRecord> PauseRunAsync(
        RunId runId,
        PauseMode mode,
        PolicyRevision expectedRevision,
        CancellationToken ct = default);

    /// <summary>Resumes a paused or newly created Run under an incremented policy revision.</summary>
    ValueTask<RunRecord> ResumeRunAsync(
        RunId runId,
        PolicyRevision expectedRevision,
        CancellationToken ct = default);

    /// <summary>Initiates hard cancellation fencing on a Run, cancelling non-terminal work without deleting committed results.</summary>
    ValueTask<RunRecord> CancelRunAsync(
        RunId runId,
        PolicyRevision expectedRevision,
        CancellationToken ct = default);

    /// <summary>Registers an active ingress producer whose seal is required before a finite Run may finalize.</summary>
    ValueTask<ProducerRecord> RegisterProducerAsync(
        RunId runId,
        string producerId,
        long generation = 1,
        CancellationToken ct = default);

    /// <summary>Seals a registered ingress producer indicating no further external tasks will arrive from it.</summary>
    ValueTask<ProducerRecord> SealProducerAsync(
        RunId runId,
        string producerId,
        long generation = 1,
        CancellationToken ct = default);

    /// <summary>Attempts to finalize a finite Run once all registered producers are sealed and no non-terminal work remains.</summary>
    ValueTask<RunFinalizationResult> TryFinalizeRunAsync(RunId runId, CancellationToken ct = default);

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

    /// <summary>
    /// Claims up to <paramref name="maxCount"/> ready tasks for a worker with monotonic lease epochs,
    /// atomically enforcing <paramref name="expectedPartitionOwnerEpoch"/> against authoritative partition ownership
    /// (<c>FOR SHARE</c> in PostgreSQL strictly after <c>runtime.run FOR SHARE</c> and before <c>runtime.task FOR UPDATE</c>;
    /// TECHNICAL-SPEC.md §12.3.2, R15).
    /// </summary>
    ValueTask<IReadOnlyList<ClaimedTask>> ClaimBatchAsync(
        RunId runId,
        PartitionId partitionId,
        WorkerId workerId,
        int maxCount,
        TimeSpan leaseDuration,
        long? expectedPartitionOwnerEpoch,
        CancellationToken ct = default)
    {
        if (expectedPartitionOwnerEpoch.HasValue)
        {
            throw new NotSupportedException(
                "Partition-fenced ClaimBatchAsync requires a frontier store that enforces expectedPartitionOwnerEpoch.");
        }

        return ClaimBatchAsync(runId, partitionId, workerId, maxCount, leaseDuration, ct);
    }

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

    /// <summary>Transitions tasks whose authoritative leases have expired back to eligible Ready (or Dead when attempts exhausted).</summary>
    ValueTask<int> RecoverExpiredLeasesAsync(
        PartitionId partitionId,
        int maxCount,
        CancellationToken ct = default);

    /// <summary>Promotes due <see cref="TaskState.RetryWait"/> tasks back to <see cref="TaskState.Ready"/>.</summary>
    ValueTask<int> PromoteDueRetryTasksAsync(
        PartitionId partitionId,
        int maxCount,
        CancellationToken ct = default);

    /// <summary>Queries the authoritative progress counters and producer seal status for a Run.</summary>
    ValueTask<FrontierProgressSnapshot> GetProgressAsync(RunId runId, CancellationToken ct = default);

    /// <summary>Retrieves a single task record by identifier, or <see langword="null"/> if absent.</summary>
    ValueTask<TaskRecord?> GetTaskAsync(GlobalTaskId taskId, CancellationToken ct = default);

    /// <summary>Queries tasks matching <paramref name="filter"/> in keyset order.</summary>
    ValueTask<IReadOnlyList<TaskRecord>> QueryTasksAsync(TaskQueryFilter filter, CancellationToken ct = default);

    /// <summary>Queries persisted business results matching <paramref name="filter"/> in keyset order.</summary>
    ValueTask<IReadOnlyList<StoredResultRecord>> QueryResultsAsync(ResultQueryFilter filter, CancellationToken ct = default);

    /// <summary>Queries immutable historical attempts for <paramref name="taskId"/> ordered by <see cref="AttemptEpoch"/>.</summary>
    ValueTask<IReadOnlyList<AttemptRecord>> QueryAttemptsAsync(GlobalTaskId taskId, CancellationToken ct = default);

    /// <summary>Queries persisted checkpoints for <paramref name="taskId"/>.</summary>
    ValueTask<IReadOnlyList<StoredCheckpointRecord>> QueryCheckpointsAsync(GlobalTaskId taskId, CancellationToken ct = default);

    /// <summary>Queries transactional outbox messages emitted for <paramref name="runId"/>.</summary>
    ValueTask<IReadOnlyList<OutboxMessage>> QueryOutboxAsync(RunId runId, int limit = 100, CancellationToken ct = default);

    /// <summary>Transitions a terminal failed or dead task back to Ready for audited replay while preserving immutable attempt history.</summary>
    ValueTask<ReplayTaskResult> ReplayTaskAsync(
        GlobalTaskId taskId,
        int additionalAttempts = 1,
        string? auditReason = null,
        CancellationToken ct = default);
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
